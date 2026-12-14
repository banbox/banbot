package runtime

import (
	"context"
	"maps"
	"slices"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// SyncMarkets is the start-up step every runtime with markets runs once, before pairs are selected and before
// any consumer starts: live robots, back-tests and tools share it.
//
//  1. Instrument sync (ormCatalog.Catalog.SyncMarkets): every market loads its venue market tables and brings the
//     instrument master up to date from its DATA venue; the rule authority is the trading venue when the market
//     has one. Only a live run on an authoritative market table refreshes stored facts and listing state; every
//     run (back-test, data run, offline run included) adds the instruments the master does not know and
//     completes the ones stored without facts, so the names below resolve on a new or a migrated database.
//  2. The instrument names of the configuration (`pairs`, `run_policy[].pairs`, `pair_params`) are resolved to
//     canonical symbols through the markets' venue tables and the catalog (ormCatalog.Catalog.ResolveConfigSymbols).
//     This is the one moment the runtime's configuration snapshot is completed; nothing reads pairs before it.
//  3. The active pairs are re-published when they came from the configuration.
//
// A runtime on a catalog that is already synced (Runtime.Fork, the session sync cache) skips step 1 and the rule
// history load: those are properties of the shared catalog, not of the run.
func (r *Runtime) SyncMarkets(ctx context.Context) ([]*ormCatalog.MarketSyncReport, *errs.Error) {
	if r == nil || r.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime is required to sync markets")
	}
	if r.Markets.Len() == 0 {
		return nil, nil
	}
	cfg := r.Config.View()
	var reports []*ormCatalog.MarketSyncReport
	if !r.symbolsSynced {
		var err *errs.Error
		reports, err = r.Symbols.SyncMarkets(ctx, r.Markets, ormCatalog.MarketSyncOptions{
			Config: cfg, DataDir: r.Config.DataDir(), Core: r.Core, NowMS: r.Clock.TimeMS(),
		})
		if err != nil {
			return reports, err
		}
		if cfg == nil {
			return reports, nil
		}
		if err := r.loadRuleHistory(ctx, cfg); err != nil {
			return reports, err
		}
		r.symbolsSynced = true
	} else if cfg == nil {
		return reports, nil
	}
	if err := r.Config.Resolve(r.Symbols.ResolveConfigSymbols); err != nil {
		return reports, err
	}
	if r.pairsFromConfig {
		r.initialPairs = slices.Clone(cfg.Pairs)
	}
	if err := r.publishPairs(r.initialPairs); err != nil {
		return reports, err
	}
	var gaps map[string][]ormCatalog.MasterFactGap
	for _, sid := range r.Core.AdmissionPairs() {
		ins := r.Symbols.BySID(sid)
		exchange := r.Symbols.SIDExchange(sid)
		if ins == nil || exchange == nil {
			return reports, errs.NewMsg(core.ErrInvalidSymbol, "instrument %d is not an instrument of markets %v", sid, r.Markets.Labels())
		}
		if ormCatalog.UsesStoredMaster(r.Symbols, exchange, ormCatalog.MarketLoadOf(r.Config, r.Core)) {
			// a run on the stored master replays nothing it holds no facts for
			if missing := ins.MissingFacts(); len(missing) > 0 {
				venue := exgvenue.VenueID(exchange)
				if gaps == nil {
					gaps = map[string][]ormCatalog.MasterFactGap{}
				}
				gaps[venue] = append(gaps[venue], ormCatalog.MasterFactGap{Sid: ins.ID, Key: ins.Key(), Missing: missing})
			}
		}
		if _, err := exgvenue.ResolveRuntimePriceSymbol(exchange, ins.Symbol); err != nil {
			return reports, errs.NewMsg(err.Code, "validate configured symbols: %s", err.Short())
		}
	}
	if len(gaps) > 0 {
		venue := slices.Sorted(maps.Keys(gaps))[0]
		return reports, ormCatalog.MasterFactsError(venue, gaps[venue])
	}
	return reports, nil
}

// loadRuleHistory makes the catalog's rule lookup time-aware for a back-test (ormCatalog.Catalog.RuleSetAt): the stored
// versions of every instrument are read once here and the order checks of the run then apply the rules that were in
// force at each bar's time; bt_rules_before_first says what applies before an instrument's earliest version. Live
// runs and tools keep the current rules. A venue with a configured market snapshot keeps the snapshot's facts: it
// is the run's explicit rule table.
func (r *Runtime) loadRuleHistory(ctx context.Context, cfg *config.Config) *errs.Error {
	if r.Core == nil || !r.Core.IsBacktest() || r.Storage == nil || r.Symbols.Storage() == nil {
		return nil
	}
	for _, market := range r.Markets.List() {
		for _, venue := range []string{market.DataVenueID(), market.TradeVenueID()} {
			if venue != "" && ormCatalog.HasMarketSnapshot(cfg, venue, r.Core) {
				return nil
			}
		}
	}
	policy := ormCatalog.RuleHistoryPolicy{BeforeFirst: cfg.RulesBeforeFirst(),
		FloorNotional: cfg.BTRulesFloorNotional, FloorQty: cfg.BTRulesFloorQty}
	report, err := r.Symbols.LoadRuleHistory(ctx, policy)
	if err != nil {
		return err
	}
	log.Info("rule history loaded", zap.Int("instruments", report.Instruments), zap.Int("versions", report.Versions),
		zap.Int("dated", report.Dated), zap.String("before_first", policy.BeforeFirst),
		zap.Time("first_version", time.UnixMilli(report.FirstVerMS).UTC()),
		zap.Time("latest_first_version", time.UnixMilli(report.LatestVerMS).UTC()))
	return nil
}

// publishPairs resolves pair names (each in every market of the runtime; `label@symbol` names one market) and
// publishes them as the active pairs of the runtime core.
func (r *Runtime) publishPairs(names []string) *errs.Error {
	if r == nil || r.Core == nil || r.Symbols == nil {
		return nil
	}
	items, err := r.Symbols.ResolveNames(names, nil, r.quoteCurrencies()...)
	if err != nil {
		return err
	}
	sids := make([]int32, 0, len(items))
	for _, ins := range items {
		sids = append(sids, ins.ID)
	}
	r.Core.SetPairs(sids, nil)
	return nil
}

// publishInitialPairs publishes the construction-time pairs as far as the catalog already knows them: the catalog
// is empty right after construction, so names it cannot resolve yet are published by SyncMarkets (or by the
// pair refresh).
func (r *Runtime) publishInitialPairs() {
	var known []string
	for _, name := range r.initialPairs {
		if _, err := r.Symbols.Lookup(name); err == nil {
			known = append(known, name)
		}
	}
	_ = r.publishPairs(known)
}

func (r *Runtime) quoteCurrencies() []string {
	if cfg := r.Config.View(); cfg != nil {
		return cfg.QuoteCurrencies()
	}
	return nil
}

// MarketOf returns the market of an instrument of this runtime (venues, accounts, profile); nil when no market
// serves it.
func (r *Runtime) MarketOf(ins *orm.Instrument) *exgmarket.MarketCtx {
	if r == nil || r.Symbols == nil {
		return nil
	}
	return r.Symbols.MarketFor(ins)
}
