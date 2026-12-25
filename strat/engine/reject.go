package engine

import (
	"sync"

	"github.com/banbox/banbot/strat/refusal"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

// ---- rejections ----

// rejectBook counts rejections by reason and by instrument and reason.
type rejectBook struct {
	mu       sync.Mutex
	byReason map[string]int
	bySymbol map[string]int
}

func (b *rejectBook) add(symbol, reason string) {
	b.mu.Lock()
	if b.byReason == nil {
		b.byReason = make(map[string]int)
		b.bySymbol = make(map[string]int)
	}
	b.byReason[reason]++
	b.bySymbol[symbol+" "+reason]++
	b.mu.Unlock()
}

func copyCounts(src map[string]int) map[string]int {
	res := make(map[string]int, len(src))
	for k, v := range src {
		res[k] = v
	}
	return res
}

// RejectCounts returns how many entries and exits were refused, by typed reason. Pre-checks of OpenOrder and
// refusals of the order manager's ledger are counted together.
func (s *State) RejectCounts() map[string]int {
	if s == nil {
		return map[string]int{}
	}
	s.rejects.mu.Lock()
	defer s.rejects.mu.Unlock()
	return copyCounts(s.rejects.byReason)
}

// RejectCountsBySymbol is RejectCounts keyed by "symbol reason".
func (s *State) RejectCountsBySymbol() map[string]int {
	if s == nil {
		return map[string]int{}
	}
	s.rejects.mu.Lock()
	defer s.rejects.mu.Unlock()
	return copyCounts(s.rejects.bySymbol)
}

// jobIndexKey identifies the job of an order.
type jobIndexKey struct {
	account, strategy, tf string
	sid                   int32
}

type jobIndex struct {
	snap *jobRegistrySnapshot
	jobs map[jobIndexKey]*strat.StratJob
}

// jobFor finds the primary job of an account, strategy, instrument and timeframe.
func (s *State) jobFor(key jobIndexKey) *strat.StratJob {
	snap := s.registrySnapshot()
	if snap == nil {
		return nil
	}
	s.eventIdxMu.Lock()
	idx := s.eventIdx
	if idx == nil || idx.snap != snap {
		idx = &jobIndex{snap: snap, jobs: make(map[jobIndexKey]*strat.StratJob)}
		for _, job := range s.CollectJobs() {
			if job == nil || job.Strat == nil || job.Ins == nil {
				continue
			}
			k := jobIndexKey{account: job.Account, strategy: job.Strat.Name, tf: job.TimeFrame, sid: job.Ins.ID}
			if _, dup := idx.jobs[k]; !dup {
				idx.jobs[k] = job
			}
		}
		s.eventIdx = idx
	}
	job := idx.jobs[key]
	s.eventIdxMu.Unlock()
	return job
}

func (s *State) nowMS() int64 {
	if s != nil && s.Clock != nil {
		return s.Clock.TimeMS()
	}
	return 0
}

// NotifyOrderRejected records that the order manager refused an entry or an exit of od (typed code) and
// queues EvtOrderRejected for the job that placed it. The one entry point for refusals after OpenOrder.
func (s *State) NotifyOrderRejected(account string, od *ormo.InOutOrder, code string, enter bool) {
	if s == nil || od == nil || od.IOrder == nil || code == "" {
		return
	}
	s.rejects.add(od.Symbol, code)
	s.observeReject(account, od, code, enter)
	// only a definite refusal of an entry that filled nothing is listed as refused; order info is writable by the
	// strategy and is not quoted
	if enter && s.RecordsRefusals() && od.EnterTag != core.EnterTagUserOpen && code != refusal.UnknownOutcome &&
		od.ExitTag != refusal.OCOExitTag && (od.Enter == nil || od.Enter.Filled == 0) {
		s.NoteRefusal(refusal.Refusal{TimeMS: s.nowMS(), Account: account, Pair: od.Symbol, Strategy: od.Strategy,
			TimeFrame: od.Timeframe, Short: od.Short, Tag: od.EnterTag, Code: code})
	}
	job := s.jobFor(jobIndexKey{account: account, strategy: od.Strategy, tf: od.Timeframe, sid: od.SignalSid()})
	if job == nil || !Of(job).Eng().WantsEvents() {
		return
	}
	rej := &strat.Rejection{Reason: code, Enter: enter, Short: od.Short, Tag: od.EnterTag, OrderID: od.ID,
		Cost: od.GetInfoFloat64(ormo.OdInfoLegalCost)}
	if od.Enter != nil {
		rej.Qty, rej.Price = od.Enter.Amount, od.InitPrice
	}
	Of(job).Eng().QueueEvent(&strat.Event{Kind: strat.EvtOrderRejected, TimeMS: s.nowMS(), Reject: rej})
}

// NotifyRequestRejected is NotifyOrderRejected for an entry request refused before an order existed.
func (s *State) NotifyRequestRejected(account string, ins *orm.Instrument, strategy, tf string, req *strat.EnterReq, code, msg string) {
	if s == nil || ins == nil || req == nil || code == "" {
		return
	}
	s.rejects.add(ins.Symbol, code)
	if s.RecordsRefusals() && req.Tag != core.EnterTagUserOpen {
		s.NoteRefusal(refusal.Refusal{TimeMS: s.nowMS(), Account: account, Pair: ins.Symbol, Strategy: strategy, TimeFrame: tf,
			Short: req.Short, Tag: req.Tag, Code: code, Msg: msg})
	}
	sid := ins.ID
	if req.SignalSid > 0 {
		sid = req.SignalSid
	}
	job := s.jobFor(jobIndexKey{account: account, strategy: strategy, tf: tf, sid: sid})
	if job == nil || !Of(job).Eng().WantsEvents() {
		return
	}
	Of(job).Eng().QueueEvent(&strat.Event{Kind: strat.EvtOrderRejected, TimeMS: s.nowMS(), Reject: &strat.Rejection{Reason: code, Enter: true,
		Short: req.Short, Tag: req.Tag, Cost: req.LegalCost, Qty: req.Amount, Msg: msg}})
}
