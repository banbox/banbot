package biz

import (
	"cmp"
	"iter"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/utils"
)

func executionMapKeys[M ~map[K]V, K cmp.Ordered, V any](items M, deps ...*RuntimeDeps) iter.Seq[K] {
	return utils.MapKeys(items, orderedBacktestFor(deps...))
}

// orderedBacktestFor: stable iteration order for all backtests (not only bt_strict).
func orderedBacktestFor(deps ...*RuntimeDeps) bool {
	if len(deps) > 0 {
		return deps[0].OrderedBacktest()
	}
	return config.OrderedBacktest()
}

func strictBacktestFor(deps ...*RuntimeDeps) bool {
	if len(deps) > 0 {
		return deps[0].StrictBacktest()
	}
	return config.StrictBacktest()
}

func executionAccountConfigs(deps *RuntimeDeps) map[string]*config.AccountConfig {
	if deps != nil {
		return deps.AccountConfigs()
	}
	return config.Accounts
}

func executionAccountNames(deps ...*RuntimeDeps) iter.Seq[string] {
	var runtimeDeps *RuntimeDeps
	if len(deps) > 0 {
		runtimeDeps = deps[0]
	}
	accounts := executionAccountConfigs(runtimeDeps)
	if len(accounts) == 1 {
		for account := range accounts {
			return func(yield func(string) bool) {
				yield(account)
			}
		}
	}
	if orderedBacktestFor(runtimeDeps) {
		return utils.MapKeys(accounts, true)
	}
	return func(yield func(string) bool) {
		for account := range accounts {
			if !yield(account) {
				return
			}
		}
	}
}

func executionStratJobs(jobs map[string]*strat.StratJob, deps ...*RuntimeDeps) iter.Seq[*strat.StratJob] {
	return func(yield func(*strat.StratJob) bool) {
		if orderedBacktestFor(deps...) {
			for key := range executionMapKeys(jobs, deps...) {
				if !yield(jobs[key]) {
					return
				}
			}
			return
		}
		for _, job := range jobs {
			if !yield(job) {
				return
			}
		}
	}
}

func executionJobEnvs(jobs map[string]*strat.JobEnv, deps ...*RuntimeDeps) iter.Seq[*strat.JobEnv] {
	return func(yield func(*strat.JobEnv) bool) {
		if orderedBacktestFor(deps...) {
			for key := range executionMapKeys(jobs, deps...) {
				if !yield(jobs[key]) {
					return
				}
			}
			return
		}
		for _, job := range jobs {
			if !yield(job) {
				return
			}
		}
	}
}

// executionOpenOrders returns the open orders; backtests get them ordered by
// (real enter time, id). Sort keys are extracted once per order instead of being
// recomputed by a comparator call per comparison, which dominated order-heavy
// backtests (every bar event sorts every open order of the account).
func executionOpenOrders(orders map[int64]*ormo.InOutOrder, deps ...*RuntimeDeps) []*ormo.InOutOrder {
	// Maps have no supplied order to preserve, including during frozen replays.
	if !orderedBacktestFor(deps...) || len(orders) < 2 {
		return utils.ValsOfMap(orders)
	}
	type keyed struct {
		ms, id int64
		od     *ormo.InOutOrder
	}
	var scratch [32]keyed
	items := scratch[:0]
	if len(orders) > len(scratch) {
		items = make([]keyed, 0, len(orders))
	}
	for _, od := range orders {
		items = append(items, keyed{od.RealEnterMS(), od.ID, od})
	}
	slices.SortFunc(items, func(a, b keyed) int {
		if a.ms != b.ms {
			if a.ms < b.ms {
				return -1
			}
			return 1
		}
		if a.id < b.id {
			return -1
		} else if a.id > b.id {
			return 1
		}
		return 0
	})
	result := make([]*ormo.InOutOrder, len(items))
	for i := range items {
		result[i] = items[i].od
	}
	return result
}

// closedBarOpenOrders is executionOpenOrders for the closed-bar loop, which asks for the account's open orders on
// every K-line of every symbol. Local backtests reuse the previous result while it still equals a fresh sort. The
// returned slice is shared between calls and must not be modified. The caller holds the open-order lock.
func (t *Trader) closedBarOpenOrders(orders map[int64]*ormo.InOutOrder, manager IOrderMgr) []*ormo.InOutOrder {
	local, ok := manager.(*LocalOrderMgr)
	if !ok || local == nil || !orderedBacktestFor(t.runtime) {
		return executionOpenOrders(orders, t.runtime)
	}
	return local.cachedOpenOrders(orders)
}

// cachedOpenOrders is executionOpenOrders for backtests with a per-manager cache: while the cached result still
// equals a fresh sort it is returned as is. The returned slice is shared between calls and must not be modified.
// The caller holds the open-order lock.
func (o *OrderMgr) cachedOpenOrders(orders map[int64]*ormo.InOutOrder) []*ormo.InOutOrder {
	deps := o.executionDeps()
	if !orderedBacktestFor(deps) {
		return executionOpenOrders(orders, deps)
	}
	if !isExecutionOrderOf(o.sortedOpens, orders) {
		sorted := executionOpenOrders(orders, deps)
		// Appending to a shared snapshot must always reallocate.
		o.sortedOpens = sorted[:len(sorted):len(sorted)]
	}
	return o.sortedOpens
}

// isExecutionOrderOf reports whether sorted holds exactly the orders of the map in strictly increasing
// (real enter time, id) order. Strictness makes that order unique, so it is what sorting the map would return.
func isExecutionOrderOf(sorted []*ormo.InOutOrder, orders map[int64]*ormo.InOutOrder) bool {
	if len(sorted) != len(orders) {
		return false
	}
	var prevMS, prevID int64
	for i, od := range sorted {
		ms, id := od.RealEnterMS(), od.ID
		if i > 0 && (ms < prevMS || ms == prevMS && id <= prevID) {
			return false
		}
		if orders[id] != od {
			return false
		}
		prevMS, prevID = ms, id
	}
	return true
}

func preserveFrozenReplayExecutionOrder(deps ...*RuntimeDeps) bool {
	if len(deps) > 0 && deps[0] != nil {
		cfg := deps[0].ConfigView()
		if cfg == nil {
			return false
		}
		return isFrozenRuntimePairs(cfg, deps[0].StrictBacktest())
	}
	pairs, _ := config.GetStaticPairs()
	return config.IsFrozenStaticPairs(pairs)
}

func executionOrderView(orders []*ormo.InOutOrder, deps ...*RuntimeDeps) []*ormo.InOutOrder {
	if !strictBacktestFor(deps...) {
		if len(deps) > 0 && deps[0] != nil {
			return orders
		}
		return legacyWalletOrderView(orders)
	}
	if preserveFrozenReplayExecutionOrder(deps...) {
		return orders
	}
	if len(deps) > 0 && deps[0] != nil {
		return orders
	}
	return legacyWalletOrderView(orders)
}

func isFrozenRuntimePairs(cfg *config.Config, strict bool) bool {
	return cfg != nil && len(cfg.Pairs) > 0 && len(cfg.PairFilters) == 0 &&
		(cfg.PairMgr == nil || !cfg.PairMgr.ForceFilters) && strict && cfg.BTNoKlineDownload
}
