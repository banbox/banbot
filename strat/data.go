package strat

import (
	"sync/atomic"

	"github.com/banbox/banbot/orm"
)

type wsSubJobSnapshot map[string]map[int32][]*StratJob

// WsSubJobRegistry is an instance-owned, immutable websocket subscription
// view. Refresh copies the owning State's registry; callbacks only load the
// published snapshot and never lock or copy maps.
type WsSubJobRegistry struct {
	state    *State
	symbols  *orm.Catalog
	snapshot atomic.Pointer[wsSubJobSnapshot]
}

/*
State 中所有的 stratName 都是 RunPolicy.ID()，不是原始策略名。后面添加了":l"或":s"后缀表示仅开多或仅开空
*/

// The job-lock helpers are no-ops for a nil state: there is no process-wide
// registry to protect.
func lockJobsReadForState(state *State) {
	if state == nil {
		return
	}
	state.jobsMu.RLock()
}

func unlockJobsReadForState(state *State) {
	if state == nil {
		return
	}
	state.jobsMu.RUnlock()
}

func lockJobsWriteForState(state *State) {
	if state == nil {
		return
	}
	state.jobsMu.Lock()
	state.jobsSnapshotDirty.Store(true)
}

func unlockJobsWriteForState(state *State) {
	if state == nil {
		return
	}
	state.jobsMu.Unlock()
}

// NewWsSubJobRegistryWithState creates a websocket subscription view backed by
// one strategy state. The state pointer is captured once at construction, so
// event dispatch remains a typed atomic snapshot load with no dynamic lookup.
func NewWsSubJobRegistryWithState(state *State, symbols *orm.Catalog) *WsSubJobRegistry {
	registry := &WsSubJobRegistry{state: state, symbols: symbols}
	registry.Refresh()
	return registry
}

// Refresh publishes the owning State's current websocket subscriptions. A
// registry without a State publishes an empty view.
func (r *WsSubJobRegistry) Refresh() {
	if r == nil {
		return
	}
	lockJobsReadForState(r.state)
	defer unlockJobsReadForState(r.state)
	var jobs map[string]map[int32]map[*StratJob]bool
	if r.state != nil {
		r.state.ensureMaps()
		jobs = r.state.wsSubJobs
	}
	snapshot := make(wsSubJobSnapshot, len(jobs))
	for msgType, pairMap := range jobs {
		pairs := make(map[int32][]*StratJob, len(pairMap))
		for pair, jobMap := range pairMap {
			jobs := make([]*StratJob, 0, len(jobMap))
			for job := range jobMap {
				if job == nil || r.symbols != nil && job.rtSymbols() != r.symbols {
					continue
				}
				jobs = append(jobs, job)
			}
			if len(jobs) > 0 {
				pairs[pair] = jobs
			}
		}
		if len(pairs) > 0 {
			snapshot[msgType] = pairs
		}
	}
	r.snapshot.Store(&snapshot)
}

// ForEach runs fn against the immutable websocket subscription view.
func (r *WsSubJobRegistry) ForEach(msgType string, sid int32, fn func(*StratJob)) {
	if fn == nil {
		return
	}
	if r == nil {
		return
	}
	snapshot := r.snapshot.Load()
	if snapshot == nil {
		return
	}
	for _, job := range (*snapshot)[msgType][sid] {
		fn(job)
	}
}

// Pairs returns the sids currently subscribed for one websocket message type.
func (r *WsSubJobRegistry) Pairs(msgType string) []int32 {
	if r == nil {
		return nil
	}
	snapshot := r.snapshot.Load()
	if snapshot == nil {
		return nil
	}
	pairMap := (*snapshot)[msgType]
	pairs := make([]int32, 0, len(pairMap))
	for pair := range pairMap {
		pairs = append(pairs, pair)
	}
	return pairs
}

// Types returns the websocket message types with registered pairs.
func (r *WsSubJobRegistry) Types() []string {
	if r == nil {
		return nil
	}
	snapshot := r.snapshot.Load()
	if snapshot == nil {
		return nil
	}
	types := make([]string, 0, len(*snapshot))
	for msgType := range *snapshot {
		types = append(types, msgType)
	}
	return types
}

var (
	FailOpenCostTooLess    = "CostTooLess"
	FailOpenBadDirtOrLimit = "BadDirtOrLimit"
	FailOpenNanNum         = "NanNum"
	FailOpenBadStopLoss    = "BadStopLoss"
	FailOpenBadTakeProfit  = "BadTakeProfit"
	FailOpenBarTooLate     = "BarTooLate"
	FailOpenNoEntry        = "NoEntry"
	FailOpenNumLimit       = "NumLimit"
	FailOpenNumLimitPol    = "NumLimitPol"
)
