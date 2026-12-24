package entry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	ords "github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	exgmarket "github.com/banbox/banbot/exg/market"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"

	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg"
)

type replayAccount struct {
	key            ledger.AccountKey
	opts           account.SharedExecutionOptions
	base           runner.Config
	seededStrategy string
	paperSink      *faccount.AccountSink
}

// mixedPairs resolves configured pair names to the instruments of the runtime (each name in every market that
// lists it, `label@symbol` for one market).
func mixedPairs(rt *runtimepkg.Runtime, names []string) ([]*orm.Instrument, error) {
	var quotes []string
	if cfg := rt.Config.View(); cfg != nil {
		quotes = cfg.QuoteCurrencies()
	}
	items, err := rt.Symbols.ResolveNames(names, nil, quotes...)
	if err != nil {
		return nil, err
	}
	return items, nil
}

func mixedTimeFrameScores(rt *runtimepkg.Runtime, pairs []*orm.Instrument) (map[int32]map[string]float64, error) {
	scores := make(map[int32]map[string]float64, len(pairs))
	for _, pair := range pairs {
		scores[pair.ID] = map[string]float64{}
	}
	for _, policy := range rt.Config.View().TimeSeriesPolicies() {
		stgy, err := rt.Strategies.NewStrategyChecked(policy)
		if err != nil {
			return nil, err
		}
		if stgy == nil {
			continue
		}
		for _, tf := range stgy.RunTimeFrames {
			for _, pair := range pairs {
				scores[pair.ID][tf] = 1
			}
		}
	}
	return scores, nil
}

// Mixed replay keeps the ordinary TS jobs and their callbacks. The historical
// input advances both engines at one visibility boundary and one account owner.
func runMixedFactorConfigs(ctx context.Context, root *Root, spec *config.Spec, configs []runner.Config, guests []ReplayGuest, writer io.Writer) (results []runner.Result, resultErr error) {
	snapshot, err := spec.ForRuntime()
	if err != nil {
		return nil, err
	}
	// offline replay: the venue sessions of the configuration, one paper account
	markets, marketsErr := exgmarket.NewMarkets(snapshot.View(), exgmarket.MarketOptions{Env: snapshot.View().Env, NetDisable: true})
	if marketsErr != nil {
		return nil, marketsErr
	}
	defer markets.Close()
	// the replay derives its bridge instruments from the venue's market table (the configured market snapshot
	// in a back-test) before any runtime exists; every runtime then runs the common start-up sync
	replayCore := core.NewStateWith(core.WithMode(core.ModeBacktest))
	for _, venue := range markets.Venues() {
		if _, loadErr := ormCatalog.LoadMarkets(nil, venue.Exchange(), false, ormCatalog.MarketLoadOf(snapshot, replayCore)); loadErr != nil {
			return nil, loadErr
		}
	}
	if bracketErr := initLeverageBrackets(markets, snapshot, core.RunModeBackTest, true, nil, map[banexg.Venue]bool{}); bracketErr != nil {
		return nil, bracketErr
	}
	return replayMixedEngines(ctx, root, spec, snapshot, markets, configs, guests, writer)
}

func mixedReplayInstrument(exchange banexg.Venue, symbol, currency string, scales ...store.MoneyScales) (ledger.Instrument, error) {
	market, err := exchange.GetMarket(symbol)
	if err != nil {
		return ledger.Instrument{}, err
	}
	settlement := exchange.CurrencyByCode(market.Settle)
	rules := banexgRules(exchange.Info().ID, market)
	if len(scales) > 0 {
		rules.Scales = scales[0] // a live ledger; a replay has none
	}
	unit, unitErr := venue.InstrumentFromBanexgMarket(symbol, market, settlement, rules)
	unit = unit.Plain() // this replay path still uses the flat fee model
	if unitErr != nil {
		return unit, unitErr
	}
	if unit.SettlementCurrency != currency {
		return unit, errors.New("mixed replay: TS settlement metadata differs from configured currency")
	}
	return unit, nil
}

func sameFactorInstrument(a, b ledger.Instrument) bool {
	return a.ID == b.ID && a.Version == b.Version && a.Valuation == b.Valuation && a.SettlementCurrency == b.SettlementCurrency && a.MoneyScale == b.MoneyScale && a.MinSteps == b.MinSteps && a.QuantityStep.Equal(b.QuantityStep) && a.ContractSize.Equal(b.ContractSize) && a.PriceTick.Equal(b.PriceTick) && a.MinNotional.Equal(b.MinNotional)
}

func mergeMixedReplayUnits(base, extra map[int32]ledger.Instrument) (map[int32]ledger.Instrument, error) {
	units := make(map[int32]ledger.Instrument, len(base)+len(extra))
	for sid, unit := range base {
		units[sid] = unit
	}
	for sid, unit := range extra {
		if previous, exists := units[sid]; exists && !sameFactorInstrument(previous, unit) {
			return nil, fmt.Errorf("mixed replay: conflicting execution unit for SID %d", sid)
		}
		units[sid] = unit
	}
	return units, nil
}

func mixedReplayExecutionSubscriptions(c runner.Config, catalog *datasource.DataSourceCatalog, symbol *orm.Instrument) []*orm.Subscription {
	subs := []*orm.Subscription{{Source: c.Prices.Source, TimeFrame: c.Prices.TimeFrame, Fields: []string{c.Prices.Field}, Ins: symbol}}
	if c.Manifest.Costs.FundingPolicy == "required-stream" || c.Manifest.Costs.FundingPolicy == "storage" {
		fundingTF := "event"
		fundingWarm := 0
		if catalog != nil {
			if src := catalog.GetDataSource(c.FundingSource); src != nil && src.Info() != nil && src.Info().TimeFrame != "" {
				fundingTF = src.Info().TimeFrame
				if fundingTF != "event" {
					fundingWarm = 1
				}
			}
		}
		subs = append(subs, &orm.Subscription{Source: c.FundingSource, TimeFrame: fundingTF, WarmupNum: fundingWarm, Fields: []string{"rate"}, Ins: symbol})
	}
	return subs
}

func saveMixedOrders(task *runtimepkg.Runtime, account, path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
		return err
	}
	staging, err := os.MkdirTemp(filepath.Dir(path), ".ts-report-")
	if err != nil {
		return err
	}
	defer os.RemoveAll(staging)
	var copies []*ormo.InOutOrder
	seen := map[int64]bool{}
	add := func(order *ormo.InOutOrder) error {
		if order == nil || seen[order.ID] {
			return nil
		}
		seen[order.ID] = true
		copies = append(copies, order.Clone())
		return nil
	}
	if shared := task.SharedExecution(); shared != nil && shared.Service().Store().HasMemoryHistory() {
		if manager, ok := biz.GetOdMgr(task.Trading, account).(*ords.TSOrderMgr); ok {
			if err := manager.VisitOrderViews(task.Context(), add); err != nil {
				return err
			}
		}
	}
	for _, order := range task.Orders.HistoricalOrders() {
		if err := add(order); err != nil {
			return err
		}
	}
	open, lock := task.Orders.GetOpenODs(account)
	lock.Lock()
	for _, order := range open {
		_ = add(order)
	}
	lock.Unlock()
	if err := opt.DumpOrdersCSV(copies, filepath.Join(staging, "orders.csv"), task.BizDeps()); err != nil {
		return err
	}
	if err := ormo.DumpOrdersGobItems(filepath.Join(staging, "orders.gob"), copies); err != nil {
		return err
	}
	for _, name := range []string{"orders.csv", "orders.gob"} {
		file, err := os.OpenFile(filepath.Join(staging, name), os.O_RDWR, 0)
		if err != nil {
			return err
		}
		if err := errors.Join(file.Sync(), file.Close()); err != nil {
			return err
		}
	}
	return os.Rename(staging, path)
}
