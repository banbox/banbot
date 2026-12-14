package goods

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/download"
	"github.com/banbox/banexg/errs"
)

// GetPairFiltersWithConfig creates filter instances using the supplied
// runtime configuration.
func GetPairFiltersWithConfig(items []*config.CommonPairFilter, withInvalid bool, cfg *config.Config) ([]Filter, *errs.Error) {
	fts := make([]Filter, 0, len(items))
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

// RefreshPairList refreshes one runtime's pair universe: RefreshSelection chooses the instruments
// of every (policy, market), their union becomes the runtime's pairs. It only updates the supplied core state;
// explicit runners never overwrite the process-wide pair and ban registries.
func RefreshPairList(deps *FilterContext, timeMS int64) ([]*orm.Instrument, *errs.Error) {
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
	for _, policy := range cfg.TimeSeriesPolicies() {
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
func (d *FilterContext) instruments(symbols []string) ([]*orm.Instrument, *errs.Error) {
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

// FilterPairs applies an already-instantiated filter chain to
// one runtime's symbols and state.
func FilterPairs(filters []Filter, deps *FilterContext, pairs []string, timeMS int64) ([]string, *errs.Error) {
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
		return deps.eachMarket(pairs, func(scoped *FilterContext, part []string) ([]string, *errs.Error) {
			return FilterPairs(filters, scoped, part, timeMS)
		})
	}
	var err *errs.Error
	for _, flt := range filters {
		if flt == nil || flt.IsDisable() {
			continue
		}
		pairs, err = flt.Apply(deps, pairs, timeMS)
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

func runtimeShowLog(deps *FilterContext) bool {
	return deps != nil && deps.ShowLog
}

// keepRetiredStaticPairs re-admits static pairs that the min-cost filter dropped only because the exchange no longer
// lists them. Only with deps.AllowRetiredPairs (factor Weights backtests, which need no exchange market metadata:
// quantities are unrounded floats, costs come from the manifest) and only for symbols whose stored data overlaps the
// backtest window (download.RetiredSymbolReplayable); the order is that of vols.
func keepRetiredStaticPairs(deps *FilterContext, vols []*SymbolVol, kept []string) []string {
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
		if _, err := download.LookupVenueMarket(deps.Exchange, item.Symbol); err == nil {
			continue // listed, dropped by the cost filter
		}
		if download.RetiredSymbolReplayable(deps.context(), deps.Symbols, info.ID, item.Symbol, deps.ConfigView()) {
			out = append(out, item.Symbol)
		}
	}
	return out
}

// freezeExplicitPairs reports whether the named pairs are the universe as written, without the volume ranking and the
// minimum-order-cost filter: always for a factor Weights backtest (deps.AllowRetiredPairs), which sizes positions in
// unrounded weights and has no order minimum, as long as no pair filter applies to the named pairs; for any other
// backtest only under bt_strict + bt_no_kline_download (useFrozenStaticPairsWithRuntime).
func freezeExplicitPairs(deps *FilterContext, cfg *config.Config, pairs []string) bool {
	if useFrozenStaticPairsWithRuntime(cfg, deps.Core, pairs) {
		return true
	}
	return deps.AllowRetiredPairs && cfg != nil && len(pairs) > 0 && len(cfg.PairFilters) == 0 &&
		(cfg.PairMgr == nil || !cfg.PairMgr.ForceFilters)
}

func useFrozenStaticPairsWithRuntime(cfg *config.Config, state *core.State, pairs []string) bool {
	if cfg == nil {
		return false
	}
	if state != nil && state.Mode() == core.ModeData && len(pairs) > 0 {
		return true
	}
	backtest := state != nil && state.IsBacktest()
	return len(pairs) > 0 && len(cfg.PairFilters) == 0 &&
		(cfg.PairMgr == nil || !cfg.PairMgr.ForceFilters) && backtest && cfg.BTStrict && cfg.BTNoKlineDownload
}
