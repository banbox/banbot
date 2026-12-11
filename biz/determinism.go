package biz

import (
	"cmp"
	"iter"
	"maps"
	"slices"
	"sync"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/utils"
)

func executionMapKeys[M ~map[K]V, K cmp.Ordered, V any](items M, deps *RuntimeDeps) iter.Seq[K] {
	return utils.MapKeys(items, orderedBacktestFor(deps))
}

// orderedBacktestFor: stable iteration order for all backtests (not only bt_strict).
func orderedBacktestFor(deps *RuntimeDeps) bool {
	return deps.OrderedBacktest()
}

func strictBacktestFor(deps *RuntimeDeps) bool {
	return deps.StrictBacktest()
}

// executionAccountConfigs returns the accounts of one runtime (nil without deps).
func executionAccountConfigs(deps *RuntimeDeps) map[string]*config.AccountConfig {
	return deps.AccountConfigs()
}

// singleAccountSeqs caches the one-account iterators: a runtime with a single account asks for it on every bar.
var singleAccountSeqs sync.Map

func singleAccountSeq(account string) iter.Seq[string] {
	if seq, ok := singleAccountSeqs.Load(account); ok {
		return seq.(iter.Seq[string])
	}
	seq := iter.Seq[string](func(yield func(string) bool) { yield(account) })
	actual, _ := singleAccountSeqs.LoadOrStore(account, seq)
	return actual.(iter.Seq[string])
}

// accountNamesCache is the sorted account-name list of one RuntimeDeps.Accounts map together with its iterator.
type accountNamesCache struct {
	names []string
	seq   iter.Seq[string]
}

func (c *accountNamesCache) matches(accounts map[string]*config.AccountConfig) bool {
	if len(c.names) != len(accounts) {
		return false
	}
	for _, name := range c.names {
		if _, ok := accounts[name]; !ok {
			return false
		}
	}
	return true
}

// executionAccountNames iterates the runtime's accounts. Backtests visit them in name order; the sorted list is
// cached on the runtime and revalidated with one lookup per account instead of a key walk and sort per bar.
func executionAccountNames(deps *RuntimeDeps) iter.Seq[string] {
	accounts := executionAccountConfigs(deps)
	if orderedBacktestFor(deps) {
		trading := deps.Trading
		if trading != nil {
			if cache := trading.acctNames.Load(); cache != nil && cache.matches(accounts) {
				return cache.seq
			}
		}
		names := slices.Sorted(maps.Keys(accounts))
		cache := &accountNamesCache{names: names, seq: slices.Values(names)}
		if trading != nil {
			trading.acctNames.Store(cache)
		}
		return cache.seq
	}
	if len(accounts) == 1 {
		for account := range accounts {
			return singleAccountSeq(account)
		}
	}
	return func(yield func(string) bool) {
		for account := range accounts {
			if !yield(account) {
				return
			}
		}
	}
}

func executionStratJobs(jobs map[string]*strat.StratJob, deps *RuntimeDeps) iter.Seq[*strat.StratJob] {
	return func(yield func(*strat.StratJob) bool) {
		if orderedBacktestFor(deps) {
			// a runtime has a handful of strategy jobs per series: sort their names in a stack buffer
			var buf [16]string
			keys := buf[:0]
			for key := range jobs {
				keys = append(keys, key)
			}
			slices.Sort(keys)
			for _, key := range keys {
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

// executionInfoJobs iterates the side-input jobs of one subscription. Backtests visit them in the legacy
// "strategy_symbol" order, then sid (a symbol listed by two markets is two jobs).
func executionInfoJobs(jobs map[strat.JobKey]*strat.StratJob, deps *RuntimeDeps) iter.Seq[*strat.StratJob] {
	return func(yield func(*strat.StratJob) bool) {
		if orderedBacktestFor(deps) {
			keys := utils.KeysOfMap(jobs)
			label := func(key strat.JobKey) string { return key.Strat + "_" + deps.sidSymbol(key.Sid) }
			slices.SortFunc(keys, func(a, b strat.JobKey) int {
				if c := cmp.Compare(label(a), label(b)); c != 0 {
					return c
				}
				return cmp.Compare(a.Sid, b.Sid)
			})
			for _, key := range keys {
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

func executionJobEnvs(jobs map[int32]*strat.JobEnv, deps *RuntimeDeps) iter.Seq[*strat.JobEnv] {
	return func(yield func(*strat.JobEnv) bool) {
		if orderedBacktestFor(deps) {
			keys := utils.KeysOfMap(jobs)
			label := func(sid int32) string {
				if env := jobs[sid]; env != nil && env.Symbol != "" {
					return env.Symbol
				}
				return deps.sidSymbol(sid)
			}
			slices.SortFunc(keys, func(a, b int32) int {
				if c := cmp.Compare(label(a), label(b)); c != 0 {
					return c
				}
				return cmp.Compare(a, b)
			})
			for _, key := range keys {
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
func executionOpenOrders(orders map[int64]*ormo.InOutOrder, deps *RuntimeDeps) []*ormo.InOutOrder {
	// Maps have no supplied order to preserve, including during frozen replays.
	if !orderedBacktestFor(deps) || len(orders) < 2 {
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
		sorted := patchExecutionOrder(o.sortedOpens, orders)
		if sorted == nil {
			sorted = executionOpenOrders(orders, deps)
		}
		// Appending to a shared snapshot must always reallocate.
		o.sortedOpens = sorted[:len(sorted):len(sorted)]
	}
	return o.sortedOpens
}

// patchExecutionOrder derives the (real enter time, id) order of orders from the previous sorted result when only
// a few orders were removed or added since (the usual change from one bar to the next). It returns a new slice
// equal to what executionOpenOrders returns, or nil when the change is too large or inconsistent.
func patchExecutionOrder(prev []*ormo.InOutOrder, orders map[int64]*ormo.InOutOrder) []*ormo.InOutOrder {
	const maxNew = 8
	if len(prev) == 0 || len(orders) < 2 || len(orders)-len(prev) > maxNew {
		return nil
	}
	kept := make([]*ormo.InOutOrder, 0, len(orders))
	var scratch [64]int64
	keptMS := scratch[:0]
	if len(orders) > len(scratch) {
		keptMS = make([]int64, 0, len(orders))
	}
	var prevMS, prevID int64
	for _, od := range prev {
		if orders[od.ID] != od {
			continue // closed or removed
		}
		ms, id := od.RealEnterMS(), od.ID
		if len(kept) > 0 && (ms < prevMS || ms == prevMS && id <= prevID) {
			return nil // an enter time changed: let the full sort decide
		}
		kept = append(kept, od)
		keptMS = append(keptMS, ms)
		prevMS, prevID = ms, id
	}
	need := len(orders) - len(kept)
	if need == 0 {
		return kept
	}
	if need < 0 || need > maxNew {
		return nil
	}
	var news [maxNew]*ormo.InOutOrder
	found := 0
	for _, od := range orders {
		ms, id := od.RealEnterMS(), od.ID
		// position of the first kept order not before (ms, id)
		lo, hi := 0, len(kept)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if keptMS[mid] < ms || keptMS[mid] == ms && kept[mid].ID < id {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(kept) && kept[lo] == od {
			continue
		}
		if found == maxNew {
			return nil
		}
		news[found] = od
		found++
	}
	if found != need {
		return nil
	}
	for _, od := range news[:found] {
		ms, id := od.RealEnterMS(), od.ID
		lo, hi := 0, len(kept)
		for lo < hi {
			mid := int(uint(lo+hi) >> 1)
			if keptMS[mid] < ms || keptMS[mid] == ms && kept[mid].ID < id {
				lo = mid + 1
			} else {
				hi = mid
			}
		}
		if lo < len(kept) && kept[lo].ID == id {
			return nil
		}
		kept = slices.Insert(kept, lo, od)
		keptMS = slices.Insert(keptMS, lo, ms)
	}
	return kept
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

func preserveFrozenReplayExecutionOrder(deps *RuntimeDeps) bool {
	cfg := deps.ConfigView()
	if cfg == nil {
		return false
	}
	return isFrozenRuntimePairs(cfg, deps.StrictBacktest())
}

func isFrozenRuntimePairs(cfg *config.Config, strict bool) bool {
	return cfg != nil && len(cfg.Pairs) > 0 && len(cfg.PairFilters) == 0 &&
		(cfg.PairMgr == nil || !cfg.PairMgr.ForceFilters) && strict && cfg.BTNoKlineDownload
}
