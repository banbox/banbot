package goods

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormDownload "github.com/banbox/banbot/orm/download"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// Validate checks the configuration when the filter is created.
func (f *VolumePairFilter) Validate() *errs.Error {
	if f.TopBy != "" && !slices.Contains(config.UniverseTopBys, f.TopBy) {
		return errs.NewMsg(core.ErrBadConfig, "%s: unknown top_by %q, expected one of: %s", f.Name, f.TopBy, strings.Join(config.UniverseTopBys, ", "))
	}
	if f.BackPeriod != "" {
		if secs, err := utils2.TFToSecSafe(f.BackPeriod); err != nil || secs <= 0 {
			return errs.NewMsg(core.ErrBadConfig, "%s: bad back_period %q, want a number and a unit like 20d or 4h", f.Name, f.BackPeriod)
		}
	}
	return nil
}

func (f *VolumePairFilter) Apply(deps *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	return f.filter(deps, symbols, timeMS)
}

func (f *VolumePairFilter) filter(deps *FilterContext, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errNoContext(f.Name)
	}
	state, exchange, cfg := deps.Symbols, deps.Exchange, deps.ConfigView()
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for volume filter")
	}
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for volume filter")
	}
	if cfg == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime config is required for volume filter")
	}
	backTf, backNum, err := deps.lookback(f.BackPeriod)
	if err != nil {
		return nil, err
	}
	symbolVols, err := deps.symbolVols(symbols, f.TopBy, backTf, backNum, timeMS, true)
	if err != nil {
		return nil, err
	}
	// turnover is compared and cut in the account base currency, whatever currencies the instruments are quoted in
	if err = deps.toBaseCurrency(symbolVols, f.TopBy, timeMS, f.TopBy != ""); err != nil {
		return nil, err
	}
	slices.SortFunc(symbolVols, compareSymbolVol)
	minValue := f.MinValue
	if !f.AllowEmpty && minValue == 0 {
		minValue = core.AmtDust
	}
	if minValue > 0 {
		for i, v := range symbolVols {
			if v.Vol >= minValue {
				continue
			}
			symbolVols = symbolVols[:i]
			break
		}
	}
	resPairs, _ := filterByMinCostWithRuntime(exchange, symbolVols, cfg, deps.ShowLog)
	if f.LimitRate > 0 && f.LimitRate < 1 {
		num := int(math.Round(f.LimitRate * float64(len(resPairs))))
		resPairs = resPairs[:num]
	}
	if f.Limit > 0 && f.Limit < len(resPairs) {
		resPairs = resPairs[:f.Limit]
	}
	return resPairs, nil
}

// Produce lists the instruments the scoped market has on its data venue and ranks them by turnover.
func (f *VolumePairFilter) Produce(deps *FilterContext, timeMS int64) (*Production, *errs.Error) {
	if deps == nil {
		return nil, errNoContext(f.Name)
	}
	state, exchange, cfg := deps.Symbols, deps.Exchange, deps.ConfigView()
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for volume pair producer")
	}
	pairs := volumeMarketSymbols(deps, exchange, cfg)
	if err := ormDownload.EnsureCurSymbolsWithRuntimeConfig(deps.Context(), state, exchange, pairs, cfg, deps.DataDir(), deps.Core); err != nil {
		return nil, err
	}
	ranked, err := f.filter(deps, pairs, timeMS)
	if err != nil {
		return nil, err
	}
	return &Production{Symbols: ranked}, nil
}

type SymbolVol struct {
	Symbol string
	Vol    float64
	Price  float64
	// Rate converts an amount in the instrument's quote currency into the account base currency; 0 = 1.
	Rate float64
}

func compareSymbolVol(a, b *SymbolVol) int {
	if result := cmp.Compare(b.Vol, a.Vol); result != 0 {
		return result
	}
	return cmp.Compare(a.Symbol, b.Symbol)
}

// GetSymbolVols loads historical volume using the supplied
// runtime policy. The explicit path never snapshots package-level backtest,
// download, clock, or storage settings.
func GetSymbolVols(deps *FilterContext, symbols []string, tf string, num int, endMS int64, withEmpty bool) ([]*SymbolVol, *errs.Error) {
	if deps == nil || deps.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for volume data")
	}
	if !deps.scoped() {
		// every market reads its own data venue; the result keeps market order
		var res []*SymbolVol
		groups, err := deps.splitByMarket(symbols)
		if err != nil {
			return nil, err
		}
		for _, group := range groups {
			if len(group.pairs) == 0 {
				continue
			}
			part, partErr := GetSymbolVols(group.deps, group.pairs, tf, num, endMS, withEmpty)
			if partErr != nil {
				return nil, partErr
			}
			res = append(res, part...)
		}
		return res, nil
	}
	return deps.symbolVols(symbols, "", tf, num, endMS, withEmpty)
}

// symbolVols loads the last num bars of timeframe tf before endMS of every symbol and averages the ranking
// value of topBy over them (see barValue). An instrument with fewer bars is empty (value 0) when withEmpty.
func (d *FilterContext) symbolVols(symbols []string, topBy, tf string, num int, endMS int64, withEmpty bool) ([]*SymbolVol, *errs.Error) {
	if d == nil || d.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for volume data")
	}
	if d.Exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "exchange is required for volume data")
	}
	symbolVols := make([]*SymbolVol, 0)
	handle := func(symbol string, klines []*banexg.Kline) {
		if len(klines) == 0 || len(klines) < num {
			if withEmpty {
				symbolVols = append(symbolVols, &SymbolVol{Symbol: symbol})
			}
			return
		}
		total := float64(0)
		slices.Reverse(klines)
		if len(klines) > num {
			klines = klines[:num]
		}
		for _, k := range klines {
			total += barValue(topBy, k)
		}
		vol := total / float64(len(klines))
		// 已倒序，选择第一个最近价格；此价格可能不是实时最新价格，但为保持品种刷新历史一致性，应固定使用此价格
		price := klines[0].Close
		if withEmpty || vol > 0 {
			symbolVols = append(symbolVols, &SymbolVol{Symbol: symbol, Vol: vol, Price: price})
		}
	}
	if err := d.loadBars(symbols, tf, num, endMS, handle); err != nil {
		return nil, err
	}
	if len(symbolVols) == 0 {
		return nil, errs.NewMsg(core.ErrRunTime, "No data found for %d pairs at %v", len(symbols), endMS)
	}
	return symbolVols, nil
}

func filterByMinCostWithRuntime(exchange banexg.Venue, symbols []*SymbolVol, cfg *config.Config, showLog bool) ([]string, map[string]float64) {
	res := make([]string, 0, len(symbols))
	skip := make(map[string]float64)
	if cfg == nil {
		cfg = &config.Config{}
	}
	accCost := float64(0)
	for name, account := range cfg.Accounts {
		if account.NoTrade {
			continue
		}
		curCost := stakeAmount(cfg, name, account)
		if curCost > accCost {
			accCost = curCost
		}
	}
	if accCost <= 0 {
		// Only no_trade accounts (or none): backtests then run on the implicit default account, which uses the global stake.
		accCost = stakeAmount(cfg, "default", nil)
	}
	for _, item := range symbols {
		mar, err := ormDownload.LookupVenueMarket(exchange, item.Symbol)
		if err != nil {
			if showLog {
				log.Warn("no market found", zap.String("symbol", item.Symbol))
			}
			skip[item.Symbol] = 0
			continue
		}
		minAmt := mar.Limits.Amount.Min
		// in the quote currency: amount x price, or the face value of an inverse contract
		minCost := banexg.FillCost(mar, minAmt, item.Price)
		// 部分市场只给出最小名义价值（Amount.Min 为 0），取两者较大者
		if mar.Limits.Cost.Min > minCost {
			minCost = mar.Limits.Cost.Min
		}
		if mar.Inverse && item.Price > 0 && strings.EqualFold(cfg.BaseCurrency, mar.Settle) {
			minCost /= item.Price // a stake in the settlement (base) currency needs no FX rate
		} else if item.Rate > 0 {
			minCost *= item.Rate // the stake is in the base currency, the market's limits in its quote currency
		}
		if accCost < minCost {
			skip[item.Symbol] = minCost
		} else {
			res = append(res, item.Symbol)
		}
	}
	if len(skip) > 0 {
		var b strings.Builder
		for key, amt := range skip {
			b.WriteString(fmt.Sprintf("%s: %v  ", key, amt))
		}
		if showLog {
			log.Warn("skip symbols as cost too big", zap.Int("num", len(skip)), zap.String("more", b.String()))
		}
	}
	return res, skip
}

func stakeAmount(cfg *config.Config, name string, account *config.AccountConfig) float64 {
	amount := cfg.StakeAmount
	if cfg.StakePct > 0 {
		// stake_pct overrides stake_amount and follows the equity, unknown at selection: only a cap bounds it
		amount = math.Inf(1)
	}
	if account != nil && account.StakeRate > 0 {
		amount *= account.StakeRate
	}
	if account != nil && account.MaxStakeAmt > 0 && account.MaxStakeAmt < amount {
		amount = account.MaxStakeAmt
	} else if cfg.MaxStakeAmt > 0 && cfg.MaxStakeAmt < amount {
		amount = cfg.MaxStakeAmt
	}
	return amount
}

// volumeMarketSymbols lists the candidates of the volume producer: the venue's current tradable markets that the
// scoped market accepts and that are quoted in one of its quote currencies (the market's `quote`, else the
// configuration's quote currencies).
func volumeMarketSymbols(deps *FilterContext, exchange banexg.Venue, cfg *config.Config) []string {
	markets := exchange.GetCurMarkets()
	pairs := make([]string, 0, len(markets))
	var quotes []string
	if deps.Market != nil {
		quotes = deps.Market.Quotes
	}
	if len(quotes) == 0 && cfg != nil {
		quotes = cfg.QuoteCurrencies()
	}
	info := exchange.Info()
	for _, pair := range slices.Sorted(maps.Keys(markets)) {
		market := markets[pair]
		if market == nil || !slices.Contains(quotes, market.Quote) {
			continue
		}
		if deps.Market != nil {
			ins, err := orm.NewInstrument(info.ID, info, market)
			if err != nil || !deps.Market.Accepts(ins.Asset, ins.Kind, ins.Inverse, ins.Quote, ins.Settle) {
				continue
			}
		}
		pairs = append(pairs, pair)
	}
	return pairs
}
