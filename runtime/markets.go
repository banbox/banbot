package runtime

import (
	"context"
	"slices"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// SyncMarkets is the start-up step every runtime with markets runs once, before pairs are selected and before
// any consumer starts: live robots, back-tests and tools share it.
//
//  1. Instrument sync (orm.Catalog.SyncMarkets): every market loads its venue market tables and brings the
//     instrument master up to date from its DATA venue; the rule authority is the trading venue when the market
//     has one. Only a live run on an authoritative market table refreshes stored facts and listing state; every
//     run (back-test, data run, offline run included) adds the instruments the master does not know and
//     completes the ones stored without facts, so the names below resolve on a new or a migrated database.
//  2. The instrument names of the configuration (`pairs`, `run_policy[].pairs`, `pair_params`) are resolved to
//     canonical symbols through the markets' venue tables and the catalog (orm.Catalog.ResolveConfigSymbols).
//     This is the one moment the runtime's configuration snapshot is completed; nothing reads pairs before it.
//  3. The active pairs are re-published when they came from the configuration.
func (r *Runtime) SyncMarkets(ctx context.Context) ([]*orm.MarketSyncReport, *errs.Error) {
	if r == nil || r.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime is required to sync markets")
	}
	if r.Markets.Len() == 0 {
		return nil, nil
	}
	cfg := r.Config.View()
	reports, err := r.Symbols.SyncMarkets(ctx, r.Markets, orm.MarketSyncOptions{
		Config: cfg, DataDir: r.Config.DataDir, Core: r.Core, NowMS: r.Clock.TimeMS(),
	})
	if err != nil {
		return reports, err
	}
	if cfg == nil {
		return reports, nil
	}
	if err := r.Symbols.ResolveConfigSymbols(cfg); err != nil {
		return reports, err
	}
	if r.pairsFromConfig {
		r.initialPairs = slices.Clone(cfg.Pairs)
	}
	if err := r.publishPairs(r.initialPairs); err != nil {
		return reports, err
	}
	for _, sid := range r.Core.AdmissionPairs() {
		ins := r.Symbols.BySID(sid)
		exchange := r.Symbols.SIDExchange(sid)
		if ins == nil || exchange == nil {
			return reports, errs.NewMsg(core.ErrInvalidSymbol, "instrument %d is not an instrument of markets %v", sid, r.Markets.Labels())
		}
		if _, err := exg.ResolveRuntimePriceSymbol(exchange, ins.Symbol); err != nil {
			return reports, errs.NewMsg(err.Code, "validate configured symbols: %s", err.Short())
		}
	}
	return reports, nil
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
func (r *Runtime) MarketOf(ins *orm.Instrument) *exg.MarketCtx {
	if r == nil || r.Symbols == nil {
		return nil
	}
	return r.Symbols.MarketFor(ins)
}
