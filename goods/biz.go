package goods

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg/errs"
)

// GetPairFiltersWithConfig creates filter instances using the supplied
// runtime configuration.
func GetPairFiltersWithConfig(items []*config.CommonPairFilter, withInvalid bool, cfg *config.Config) ([]IFilter, *errs.Error) {
	fts := make([]IFilter, 0, len(items))
	// 未启用定期刷新，则允许成交量为空的品种
	allowEmpty := true
	if cfg != nil && cfg.PairMgr != nil {
		allowEmpty = cfg.PairMgr.Cron == ""
	}

	for _, item := range items {
		// Use the new registry system to create filters
		output, err := CreateFilter(item, allowEmpty)
		if err != nil {
			return nil, err
		}

		if withInvalid || !output.IsDisable() {
			fts = append(fts, output)
		}
	}
	return fts, nil
}

/*
RefreshPairList

刷新交易品种，如果alignStart=true，则计算当前时间前一个cron的触发时间对应的交易品种
更新core.Pairs和core.PairsMap
*/

// RefreshPairListWithRuntimeDeps refreshes one runtime's pair universe: RefreshSelection chooses the instruments
// of every (policy, market), their union becomes the runtime's pairs. It only updates the supplied core state;
// explicit runners never overwrite the process-wide pair and ban registries.
func RefreshPairListWithRuntimeDeps(deps *RuntimeDeps, timeMS int64) ([]*orm.Instrument, *errs.Error) {
	sel, err := RefreshSelection(deps, timeMS)
	if err != nil {
		return nil, err
	}
	cfg := deps.ConfigView()
	deps.SkippedPairs = sel.Skipped
	pairs := sel.Instruments()
	// Names configured by policies (`run_policy[].pairs`) stay eligible for order admission.
	var labels []string
	additional := make([]int32, 0)
	for _, policy := range cfg.RunPolicy {
		if policy == nil || len(policy.Pairs) == 0 {
			continue
		}
		if markets := cfg.PolicyMarkets(policy); len(markets) > 0 {
			labels = markets
		} else {
			labels = nil
		}
		items, err := deps.Symbols.ResolveNames(policy.Pairs, labels, cfg.QuoteCurrencies()...)
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			additional = append(additional, item.ID)
		}
	}
	sids := make([]int32, 0, len(pairs))
	for _, item := range pairs {
		sids = append(sids, item.ID)
	}
	deps.Core.SetPairs(sids, additional)
	for _, sid := range deps.Core.BannedPairs() {
		if !deps.Core.PairEnabled(sid) {
			deps.Core.SetPairBanUntil(sid, 0)
		}
	}
	return pairs, nil
}

// instruments turns the symbols selected in the market of deps into its instruments, in order.
func (d *RuntimeDeps) instruments(symbols []string) ([]*orm.Instrument, *errs.Error) {
	res := make([]*orm.Instrument, 0, len(symbols))
	for _, symbol := range symbols {
		var item *orm.Instrument
		var err *errs.Error
		if d.Market != nil {
			item, err = d.Symbols.ResolveIn(d.Market, symbol)
		} else {
			item, err = d.Symbols.Lookup(symbol)
		}
		if err != nil {
			return nil, err
		}
		res = append(res, item)
	}
	return res, nil
}

// FilterPairsWithRuntimeDeps applies an already-instantiated filter chain to
// one runtime's symbols and state.
func FilterPairsWithRuntimeDeps(filters []IFilter, deps *RuntimeDeps, pairs []string, timeMS int64) ([]string, *errs.Error) {
	if deps == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime dependencies are required for pair filtering")
	}
	if deps.Symbols == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime symbol state is required for pair filtering")
	}
	if deps.ConfigView() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime config is required for pair filtering")
	}
	if deps.Core == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "runtime core state is required for pair filtering")
	}
	if !deps.scoped() {
		// every market filters its own pairs against its own data venue
		return deps.eachMarket(pairs, func(scoped *RuntimeDeps, part []string) ([]string, *errs.Error) {
			return FilterPairsWithRuntimeDeps(filters, scoped, part, timeMS)
		})
	}
	var err *errs.Error
	for _, flt := range filters {
		if flt == nil || flt.IsDisable() {
			continue
		}
		if runtimeFilter, ok := flt.(RuntimeFilter); ok {
			pairs, err = runtimeFilter.FilterWithRuntimeDeps(deps, pairs, timeMS)
		} else {
			pairs, err = flt.Filter(pairs, timeMS)
		}
		if err != nil {
			return nil, err
		}
	}
	return pairs, nil
}

func pairFilters(cfg *config.Config) []*config.CommonPairFilter {
	if cfg != nil {
		return cfg.PairFilters
	}
	return nil
}

func pairMgr(cfg *config.Config) *config.PairMgrConfig {
	if cfg != nil {
		return cfg.PairMgr
	}
	return nil
}

func pairMgrForceFilters(cfg *config.Config) bool {
	mgr := pairMgr(cfg)
	return mgr != nil && mgr.ForceFilters
}

func runtimeShowLog(deps *RuntimeDeps) bool {
	return deps != nil && deps.ShowLog
}

// keepRetiredStaticPairs re-admits static pairs that the min-cost filter dropped only because the exchange no longer
// lists them. Only with deps.AllowRetiredPairs (factor Weights backtests, which need no exchange market metadata:
// quantities are unrounded floats, costs come from the manifest) and only for symbols whose stored data overlaps the
// backtest window (orm.RetiredSymbolReplayable); the order is that of vols.
func keepRetiredStaticPairs(deps *RuntimeDeps, vols []*SymbolVol, kept []string) []string {
	if deps == nil || !deps.AllowRetiredPairs || deps.Symbols == nil || deps.Exchange == nil || deps.ConfigView() == nil {
		return kept
	}
	info := deps.Exchange.Info()
	if info == nil {
		return kept
	}
	has := make(map[string]bool, len(kept))
	for _, symbol := range kept {
		has[symbol] = true
	}
	out := make([]string, 0, len(vols))
	for _, item := range vols {
		if has[item.Symbol] {
			out = append(out, item.Symbol)
			continue
		}
		if _, err := orm.LookupVenueMarket(deps.Exchange, item.Symbol); err == nil {
			continue // listed, dropped by the cost filter
		}
		if orm.RetiredSymbolReplayable(deps.Symbols, info.ID, item.Symbol, deps.ConfigView()) {
			out = append(out, item.Symbol)
		}
	}
	return out
}

func useFrozenStaticPairsWithRuntime(cfg *config.Config, state *core.State, pairs []string) bool {
	if cfg == nil {
		return false
	}
	if state != nil && state.RunMode == core.RunModeData && len(pairs) > 0 {
		return true
	}
	backtest := state != nil && state.BackTestMode
	return len(pairs) > 0 && len(cfg.PairFilters) == 0 &&
		(cfg.PairMgr == nil || !cfg.PairMgr.ForceFilters) && backtest && cfg.BTStrict && cfg.BTNoKlineDownload
}
