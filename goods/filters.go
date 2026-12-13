package goods

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"slices"
	"strings"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/stats"
	"github.com/banbox/banbot/stats/corr"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"

	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
	"gonum.org/v1/gonum/floats"
)

func (f *BaseFilter) IsDisable() bool {
	return f.Disable
}

func (f *BaseFilter) GetName() string {
	return f.Name
}

// errNeedRuntime is returned by the dependency-free IFilter methods of filters
// that read symbols, history or exchange metadata: those only run through
// RuntimeFilter with one runtime's dependencies.
func errNeedRuntime(name string) *errs.Error {
	return errs.NewMsg(core.ErrRunTime, "pair filter %s requires runtime dependencies", name)
}

func (f *AgeFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	return nil, errNeedRuntime(f.Name)
}

func (f *AgeFilter) FilterRuntime(deps *RuntimeDeps, symbols []string, timeMS int64) ([]string, *errs.Error) {
	return f.filter(deps, symbols, timeMS)
}

func (f *AgeFilter) filter(deps *RuntimeDeps, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if f.Min == 0 && f.Max == 0 {
		return symbols, nil
	}
	if deps == nil {
		return nil, errNeedRuntime(f.Name)
	}
	state, exchange, coreState := deps.Symbols, deps.Exchange, deps.Core
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for age filter")
	}
	if f.AllowEmpty && coreState == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime core state is required for age filter with allow_empty")
	}
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for age filter")
	}
	dayMs := int64(utils2.TFToSecs("1d") * 1000)
	result := make([]string, 0, len(symbols))
	exInfo := exchange.Info()
	var exsMap map[int32]*orm.Instrument
	if deps.Market != nil {
		exsMap = state.ListMarket(deps.Market)
	} else {
		exsMap = state.ListSession(exInfo.ID, exInfo.MarketType)
	}
	var sess *ormStorage.Queries
	var conn *pgxpool.Conn
	var err *errs.Error
	if deps.Storage != nil {
		sess, conn, err = deps.Storage.Conn(context.Background())
	} else {
		sess, conn, err = state.Conn(context.Background())
	}
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	pairMap := make(map[string]*orm.Instrument)
	for _, exs := range exsMap {
		pairMap[exs.Symbol] = exs
	}
	careMap := make(map[int32]*orm.Instrument)
	for _, p := range symbols {
		if exs, ok := pairMap[p]; ok {
			careMap[exs.ID] = exs
		} else {
			return nil, errs.NewMsg(errs.CodeSymbolInvalid, "unknown %v", p)
		}
	}
	err = download.EnsureListDatesWithStateAndOptions(sess, state, exchange, careMap, nil,
		ormStorage.NewKlineRuntimeOptions(deps.Core, deps.ConfigView(), runtimeFilterNow(deps, timeMS), deps.Storage))
	if err != nil {
		return nil, err
	}
	minStartMS := timeMS - dayMs*int64(f.Min)
	valids := make(map[string]bool)
	for _, exs := range careMap {
		if exs.ListMs > 0 {
			days := int((timeMS - exs.ListMs) / dayMs)
			if f.Max > 0 && days > f.Max {
				continue
			} else if f.Min > 0 && days < f.Min {
				if f.AllowEmpty {
					coreState.SetPairBanUntil(exs.ID, minStartMS)
				} else {
					continue
				}
			}
			valids[exs.Symbol] = true
		} else {
			log.Info("listMs is empty", zap.String("key", exs.Symbol))
		}
		// ListMs=0表示尚未开始交易
	}
	for _, p := range symbols {
		if _, ok := valids[p]; ok {
			result = append(result, p)
		}
	}
	return result, nil
}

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

func (f *VolumePairFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	return nil, errNeedRuntime(f.Name)
}

func (f *VolumePairFilter) FilterRuntime(deps *RuntimeDeps, symbols []string, timeMS int64) ([]string, *errs.Error) {
	return f.filter(deps, symbols, timeMS)
}

func (f *VolumePairFilter) filter(deps *RuntimeDeps, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errNeedRuntime(f.Name)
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
func (f *VolumePairFilter) Produce(deps *RuntimeDeps, timeMS int64) (*Production, *errs.Error) {
	if deps == nil {
		return nil, errNeedRuntime(f.Name)
	}
	state, exchange, cfg := deps.Symbols, deps.Exchange, deps.ConfigView()
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for volume pair producer")
	}
	pairs := volumeMarketSymbols(deps, exchange, cfg)
	if err := download.EnsureCurSymbolsWithRuntimeConfig(state, exchange, pairs, cfg, deps.DataDir(), deps.Core); err != nil {
		return nil, err
	}
	ranked, err := f.filter(deps, pairs, timeMS)
	if err != nil {
		return nil, err
	}
	return &Production{Symbols: ranked}, nil
}

func (d *RuntimeDeps) querySeries(exs *orm.Instrument, timeframe string, startMS, endMS int64, limit int) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	if d == nil || d.Symbols == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for historical filter")
	}
	var sess *ormStorage.Queries
	var conn *pgxpool.Conn
	var err *errs.Error
	if d.Storage != nil {
		sess, conn, err = d.Storage.Conn(context.Background())
	} else {
		sess, conn, err = d.Symbols.Conn(context.Background())
	}
	if err != nil {
		return nil, nil, err
	}
	defer conn.Release()
	sess = catalog.On(sess).WithSeriesCatalog(d.Symbols).WithExchange(d.Exchange).WithKlineRuntimeOptions(
		ormStorage.NewKlineRuntimeOptions(d.Core, d.ConfigView(), runtimeFilterNow(d, endMS), d.Storage))
	return series.On(sess).GetSeries(exs, timeframe, startMS, endMS, limit, false)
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
func GetSymbolVols(deps *RuntimeDeps, symbols []string, tf string, num int, endMS int64, withEmpty bool) ([]*SymbolVol, *errs.Error) {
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
func (d *RuntimeDeps) symbolVols(symbols []string, topBy, tf string, num int, endMS int64, withEmpty bool) ([]*SymbolVol, *errs.Error) {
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

// loadBars hands the last num bars of timeframe tf before endMS of every symbol to handle: RuntimeDeps.LoadBars
// when set, else the stored bars (downloaded first when the runtime allows it).
func (d *RuntimeDeps) loadBars(symbols []string, tf string, num int, endMS int64, handle func(string, []*banexg.Kline)) *errs.Error {
	if d.LoadBars != nil {
		return d.LoadBars(d, symbols, tf, num, endMS, handle)
	}
	storage := d.Storage
	if storage == nil {
		storage = d.Symbols.Storage()
	}
	options := ormStorage.NewKlineRuntimeOptions(d.Core, d.ConfigView(), runtimeFilterNow(d, endMS), storage)
	return download.FastBulkOHLCVWithSymbolStateAndOptions(d.Symbols, d.Exchange, symbols, tf, 0, endMS, num,
		func(symbol, _ string, klines []*banexg.Kline, _ []*orm.AdjInfo) { handle(symbol, klines) }, options)
}

// barValue is the ranking value of one bar. top_by amount / quote use the turnover column the bar family
// stores (crypto `quote`, stock and future `amount`, both read as Kline.Quote); a bar that carries none, and the
// default ranking (""), value the bar as close * volume. top_by volume uses the traded volume.
func barValue(topBy string, k *banexg.Kline) float64 {
	switch topBy {
	case config.TopByVolume:
		return k.Volume
	case config.TopByAmount, config.TopByQuote:
		if k.Quote > 0 {
			return k.Quote
		}
	}
	return k.Close * k.Volume
}

// lookback turns a back_period into the bars to read. Periods are counted in the market's own trading time: Nd
// is the last N trading days (N daily bars), a period below a day is that many bars of the hour/minute
// timeframe. On a market that trades around the clock a week or a month is 7 or 30 days as before; on a market
// with a trading calendar they are ambiguous (5 or 7 trading days?) and rejected: write the days.
func (d *RuntimeDeps) lookback(period string) (string, int, *errs.Error) {
	if period == "" {
		period = "1d"
	}
	secs, err := utils2.TFToSecSafe(period)
	if err != nil || secs <= 0 {
		return "", 0, errs.NewMsg(core.ErrBadConfig, "bad back_period %q, want a number and a unit like 20d or 4h", period)
	}
	if secs >= 7*utils2.SecsDay && !d.aroundTheClock() && !strings.HasSuffix(period, "d") {
		return "", 0, errs.NewMsg(core.ErrBadConfig,
			"back_period %q is ambiguous on market %s, which has a trading calendar: count trading days (e.g. %dd)",
			period, d.marketLabel(), secs/utils2.SecsDay)
	}
	tf, num := calendar.SecsToTfNum(secs)
	return tf, num, nil
}

func runtimeFilterNow(deps *RuntimeDeps, _ int64) int64 {
	if deps != nil && deps.Clock != nil {
		return deps.Clock.TimeMS()
	}
	return 0
}

func filterByMinCostWithRuntime(exchange banexg.BanExchange, symbols []*SymbolVol, cfg *config.Config, showLog bool) ([]string, map[string]float64) {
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
		mar, err := download.LookupVenueMarket(exchange, item.Symbol)
		if err != nil {
			if showLog {
				log.Warn("no market found", zap.String("symbol", item.Symbol))
			}
			skip[item.Symbol] = 0
			continue
		}
		minAmt := mar.Limits.Amount.Min
		minCost := minAmt * item.Price
		// 部分市场只给出最小名义价值（Amount.Min 为 0），取两者较大者
		if mar.Limits.Cost.Min > minCost {
			minCost = mar.Limits.Cost.Min
		}
		if item.Rate > 0 {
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
	if account != nil && account.StakePctAmt > 0 {
		amount = account.StakePctAmt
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
func volumeMarketSymbols(deps *RuntimeDeps, exchange banexg.BanExchange, cfg *config.Config) []string {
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
			if err != nil || !deps.Market.Accepts(ins.Asset, ins.Kind, ins.Quote, ins.Settle) {
				continue
			}
		}
		pairs = append(pairs, pair)
	}
	return pairs
}

func (f *PriceFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	return nil, errNeedRuntime(f.Name)
}

func (f *PriceFilter) FilterRuntime(deps *RuntimeDeps, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errNeedRuntime(f.Name)
	}
	return filterByOHLCV(deps, symbols, "1h", timeMS, 1, core.AdjFront,
		func(s string, klines []*banexg.Kline) bool {
			if len(klines) == 0 {
				return f.AllowEmpty
			}
			return f.validatePrice(s, klines[len(klines)-1].Close, deps.Exchange)
		})
}

func (f *PriceFilter) validatePrice(symbol string, price float64, exchange banexg.BanExchange) bool {
	if exchange == nil {
		return false
	}
	if f.Precision > 0 {
		pip, err := exchange.PriceOnePip(symbol)
		if err != nil {
			log.Error("get one pip of price fail", zap.String("symbol", symbol))
			return false
		}
		chgPrec := pip / price
		if chgPrec > f.Precision {
			log.Info("PriceFilter drop, 1 unit fail", zap.String("pair", symbol), zap.Float64("p", chgPrec))
			return false
		}
	}

	if f.MaxUnitValue > 0 {
		market, err := exchange.GetMarket(symbol)
		if err != nil {
			log.Error("PriceFilter drop, market not exist", zap.String("pair", symbol))
			return false
		}
		if unit := buyUnit(market); unit > 0 {
			unitVal := unit * price
			if unitVal > f.MaxUnitValue {
				log.Info("PriceFilter drop, unit value too small", zap.String("pair", symbol),
					zap.Float64("uv", unitVal))
				return false
			}
		}
	}

	if f.Min > 0 && price < f.Min {
		log.Info("PriceFilter drop, price too small", zap.String("pair", symbol), zap.Float64("price", price))
		return false
	}

	if f.Max > 0 && f.Max < price {
		log.Info("PriceFilter drop, price too big", zap.String("pair", symbol), zap.Float64("price", price))
		return false
	}
	return true
}

// buyUnit is the smallest quantity increment of a buy order: the venue's buy step (board lot of a stock), else
// the amount precision step. 0 = unknown.
func buyUnit(market *banexg.Market) float64 {
	if market.Rules != nil && market.Rules.BuyQtyStep > 0 {
		return market.Rules.BuyQtyStep
	}
	if lot := market.BoardLot(); lot > 1 {
		return lot
	}
	if market.Precision == nil {
		return 0
	}
	unit := market.Precision.Amount
	if unit > 0 && market.Precision.ModeAmount != banexg.PrecModeTickSize {
		unit = math.Pow(0.1, unit)
	}
	return unit
}

func (f *RateOfChangeFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	return nil, errNeedRuntime(f.Name)
}

func (f *RateOfChangeFilter) FilterRuntime(deps *RuntimeDeps, symbols []string, timeMS int64) ([]string, *errs.Error) {
	return filterByOHLCV(deps, symbols, "1d", timeMS, f.BackDays, core.AdjFront, f.validate)
}

func (f *RateOfChangeFilter) validate(pair string, arr []*banexg.Kline) bool {
	if len(arr) == 0 {
		return f.AllowEmpty
	}
	hhigh := arr[0].High
	llow := arr[0].Low
	for _, k := range arr[1:] {
		hhigh = max(hhigh, k.High)
		llow = min(llow, k.Low)
	}
	roc := float64(0)
	if llow > 0 {
		roc = (hhigh - llow) / llow
	}
	if f.Min > roc {
		log.Info("RateOfChangeFilter drop by min", zap.String("pair", pair), zap.Float64("roc", roc))
		return false
	}
	if f.Max > 0 && f.Max < roc {
		log.Info("RateOfChangeFilter drop by max", zap.String("pair", pair), zap.Float64("roc", roc))
		return false
	}
	return true
}

func filterByOHLCV(deps *RuntimeDeps, symbols []string, timeFrame string, endMS int64, limit int,
	adj int, cb func(string, []*banexg.Kline) bool,
) ([]string, *errs.Error) {
	if deps == nil || deps.Exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for historical filter")
	}
	if deps.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for historical filter")
	}
	options := ormStorage.NewKlineRuntimeOptions(deps.Core, deps.ConfigView(), runtimeFilterNow(deps, endMS), deps.Storage)
	var has = make(map[string]struct{})
	handle := func(pair string, _ string, arr []*banexg.Kline, adjs []*orm.AdjInfo) {
		arr = download.ApplyAdj(adjs, arr, adj, endMS, 0)
		if cb(pair, arr) {
			has[pair] = struct{}{}
		}
	}
	if err := download.FastBulkOHLCVWithSymbolStateAndOptions(deps.Symbols, deps.Exchange, symbols, timeFrame,
		0, endMS, limit, handle, options); err != nil {
		return nil, err
	}
	result := make([]string, 0, len(has))
	for _, pair := range symbols {
		if _, ok := has[pair]; ok {
			result = append(result, pair)
		}
	}
	return result, nil
}

func (f *CorrelationFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	return nil, errNeedRuntime(f.Name)
}

func (f *CorrelationFilter) FilterRuntime(deps *RuntimeDeps, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errNeedRuntime(f.Name)
	}
	return f.filter(deps, deps.Symbols, deps.Exchange, symbols, timeMS)
}

func (f *CorrelationFilter) filter(deps *RuntimeDeps, state *catalog.Catalog,
	exchange banexg.BanExchange, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if exchange == nil {
		return nil, errs.NewMsg(core.ErrExgNotInit, "runtime exchange is required for correlation filter")
	}
	if state == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for correlation filter")
	}
	if f.Timeframe == "" || f.BackNum == 0 || f.Max == 0 && f.TopN == 0 && f.TopRate == 0 {
		return symbols, nil
	}
	if f.BackNum < 10 {
		return nil, errs.NewMsg(errs.CodeParamInvalid, "`CorrelationFilter.back_num` should >= 10, cur: %v", f.BackNum)
	}
	topN := correlationTopN(f.TopN, f.TopRate, len(symbols))
	var skips []string
	var names = make([]string, 0, len(symbols))
	var dataArr = make([][]float64, 0, len(symbols))
	for _, pair := range symbols {
		exs, err := state.Resolve(pair)
		if err != nil {
			skips = append(skips, pair)
			continue
		}
		_, rows, err := deps.querySeries(exs, f.Timeframe, 0, timeMS, f.BackNum)
		if err != nil || len(rows)*2 < f.BackNum {
			skips = append(skips, pair)
			continue
		}
		prices := make([]float64, 0, len(rows))
		badRow := false
		for _, row := range rows {
			closeVal, err_ := row.CloseValue()
			if err_ != nil {
				skips = append(skips, pair)
				badRow = true
				break
			}
			prices = append(prices, closeVal)
		}
		if badRow {
			continue
		}
		names = append(names, pair)
		if len(prices) > f.BackNum {
			prices = prices[:f.BackNum]
		}
		dataArr = append(dataArr, prices)
	}
	nameNum := len(names)
	if nameNum <= 3 {
		log.Warn("too less symbols, skip CorrelationFilter", zap.Int("num", nameNum))
		return symbols, nil
	}
	if len(skips) > 0 {
		log.Warn("skip for klines too less", zap.Strings("codes", skips))
	}
	mat, avgs, err_ := corr.CalcCorrMat(f.BackNum, dataArr, true)
	if err_ != nil {
		return nil, errs.New(errs.CodeRunTime, err_)
	}
	if f.Sort != "asc" && f.Sort != "desc" {
		// Use default sorting 使用默认排序
		result := make([]string, 0, nameNum)
		for i, avg := range avgs {
			if f.Min != 0 && avg < f.Min {
				continue
			}
			if f.Max != 0 && avg > f.Max {
				continue
			}
			result = append(result, names[i])
			if topN > 0 && len(result) >= topN {
				break
			}
		}
		return result, nil
	}
	// 按要求基于平均相似度排序
	lefts := make(map[int]bool)
	for i := range avgs {
		lefts[i] = true
	}
	isAsc := f.Sort == "asc"
	it := &IdVal{Id: 0, Val: avgs[0]}
	for id := 1; id < len(avgs); id++ {
		if betterCorrelationCandidate(avgs[id], id, it.Val, it.Id, isAsc) {
			it = &IdVal{Id: id, Val: avgs[id]}
		}
	}
	sels := make([]*IdVal, 0, len(avgs))
	sels = append(sels, it)
	delete(lefts, it.Id)
	for len(lefts) > 0 {
		// 针对每个剩余标的，计算与所有sels的平均相似度
		it = nil
		for id := range lefts {
			vals := make([]float64, 0, len(sels))
			for _, v := range sels {
				vals = append(vals, mat.At(id, v.Id))
			}
			avg := floats.Sum(vals) / float64(len(vals))
			if it == nil || betterCorrelationCandidate(avg, id, it.Val, it.Id, isAsc) {
				it = &IdVal{Id: id, Val: avg}
			}
		}
		sels = append(sels, &IdVal{Id: it.Id, Val: avgs[it.Id]})
		delete(lefts, it.Id)
	}
	// 按规则过滤
	result := make([]string, 0, nameNum)
	for _, item := range sels {
		if f.Min != 0 && item.Val < f.Min {
			continue
		}
		if f.Max != 0 && item.Val > f.Max {
			continue
		}
		result = append(result, names[item.Id])
		if topN > 0 && len(result) >= topN {
			break
		}
	}
	return result, nil
}

// correlationTopN resolves the effective top count without mutating the filter.
func correlationTopN(topN int, topRate float64, total int) int {
	if topRate > 0 {
		rateNum := int(math.Round(float64(total) * topRate))
		if topN == 0 || topN > rateNum {
			return rateNum
		}
	}
	return topN
}

func betterCorrelationCandidate(value float64, id int, currentValue float64, currentID int, ascending bool) bool {
	valueFinite := !math.IsNaN(value) && !math.IsInf(value, 0)
	currentFinite := !math.IsNaN(currentValue) && !math.IsInf(currentValue, 0)
	if valueFinite != currentFinite {
		return valueFinite
	}
	if !valueFinite || value == currentValue {
		return id < currentID
	}
	if ascending {
		return value < currentValue
	}
	return value > currentValue
}

type IdVal struct {
	Id  int
	Val float64
}

func (f *VolatilityFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	return nil, errNeedRuntime(f.Name)
}

func (f *VolatilityFilter) FilterRuntime(deps *RuntimeDeps, symbols []string, timeMS int64) ([]string, *errs.Error) {
	return filterByOHLCV(deps, symbols, "1d", timeMS, f.BackDays, core.AdjFront,
		func(s string, klines []*banexg.Kline) bool {
			if len(klines) == 0 {
				return f.AllowEmpty
			}
			data := make([]float64, 0, len(klines))
			for i, value := range klines[1:] {
				data = append(data, value.Close/klines[i].Close)
			}
			result := stats.StdDevVolatility(data, 1)
			if result < f.Min || f.Max > 0 && result > f.Max {
				log.Info("VolatilityFilter drop", zap.String("pair", s), zap.Float64("v", result))
				return false
			}
			return true
		})
}

func (f *SpreadFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	return symbols, nil
}

func (f *BlockFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	if len(f.Pairs) == 0 {
		return symbols, nil
	}
	if f.pairMap == nil {
		f.pairMap = make(map[string]bool)
		for _, p := range f.Pairs {
			f.pairMap[p] = true
		}
	}
	res := make([]string, 0, len(symbols))
	for _, s := range symbols {
		if _, ok := f.pairMap[s]; !ok {
			res = append(res, s)
		}
	}
	return res, nil
}

// FilterRuntime drops the blocked instruments of the scoped market. The configured names resolve like
// every configured name (orm.Catalog.MarketSymbol): a full symbol or a short name of the market; a name the
// market does not know blocks nothing there.
func (f *BlockFilter) FilterRuntime(deps *RuntimeDeps, symbols []string, timeMS int64) ([]string, *errs.Error) {
	if len(f.Pairs) == 0 || deps == nil || deps.Market == nil || deps.Symbols == nil {
		return f.Filter(symbols, timeMS)
	}
	var prefer []string
	if deps.ConfigView() != nil {
		prefer = deps.ConfigView().QuoteCurrencies()
	}
	blocked := make(map[string]bool, len(f.Pairs))
	for _, name := range f.Pairs {
		blocked[name] = true
		if symbol, err := deps.Symbols.MarketSymbol(deps.Market, name, prefer...); err == nil {
			blocked[symbol] = true
		}
	}
	res := make([]string, 0, len(symbols))
	for _, s := range symbols {
		if !blocked[s] {
			res = append(res, s)
		}
	}
	return res, nil
}

func (f *OffsetFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	res := slices.Clone(symbols)
	if f.Reverse {
		slices.Reverse(res)
	}
	if f.Offset >= len(res) {
		res = res[:0]
	} else if f.Offset > 0 {
		res = res[f.Offset:]
	}
	if f.Rate > 0 && f.Rate < 1 {
		num := int(math.Round(float64(len(res)) * f.Rate))
		res = res[:num]
	}
	if f.Limit > 0 && f.Limit < len(res) {
		res = res[:f.Limit]
	}
	return res, nil
}

func (f *ShuffleFilter) Filter(symbols []string, timeMS int64) ([]string, *errs.Error) {
	res := slices.Clone(symbols)
	rand.New(rand.NewSource(int64(f.Seed))).Shuffle(len(res), func(i, j int) {
		res[i], res[j] = res[j], res[i]
	})
	return res, nil
}
