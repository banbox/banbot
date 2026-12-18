package strat

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// FuncProcessOrders processes pending requests through a job's owning runtime.
type FuncProcessOrders = func(*StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error)

// ExecState is the per-job lock and request-queue bookkeeping shared by the strategy API and the engine. It is
// intentionally per job: it protects only the mutable execution fields of the job (the order lists, counts and
// request queues); registry locks continue to protect job membership. Keeping it separate from network and
// callback code gives callers a short critical section and avoids lock re-entry when a strategy callback queues a
// follow-up order. The exported fields belong to the engine (strat/engine drives the drain protocol and the roll
// hand-off under Mu); the unexported ones belong to the strategy API.
type ExecState struct {
	Mu sync.Mutex
	// Processing is set while one goroutine drains the request queues (engine.Job.BeginOrderProcessing).
	Processing bool
	// CallbackEvent/CallbackOrdinal give the requests queued by one callback a stable command identity.
	CallbackEvent   string
	CallbackOrdinal int
	// DecisionTF is the timeframe of the auxiliary-series callback in progress ("" outside one): requests drained
	// while it is set were decided on a bar of that timeframe, not of the job's run timeframe.
	DecisionTF string
	// PairRemovalPending marks a job whose pair is being rotated out.
	PairRemovalPending bool
	// RollHeld are the roll entries held until the new contract has a price.
	RollHeld []*EnterReq

	peakEquity float64
	bars       atomic.Pointer[BarHistory]
	locals     sync.Map
}

func (s *StratJob) executionState() *ExecState {
	if s == nil {
		return nil
	}
	state := s.exec.Load()
	if state == nil {
		candidate := &ExecState{}
		if s.exec.CompareAndSwap(nil, candidate) {
			state = candidate
		} else {
			state = s.exec.Load()
		}
	}
	return state
}

// IsWarmUp reports whether the job is replaying warm-up bars: callbacks still run, but order requests are dropped.
func (s *StratJob) IsWarmUp() bool {
	if s == nil {
		return false
	}
	state := s.executionState()
	state.Mu.Lock()
	warmup := s.warmUp
	state.Mu.Unlock()
	return warmup
}

func (s *StratJob) enqueueEntry(req *EnterReq) bool {
	if s == nil || req == nil {
		return false
	}
	state := s.executionState()
	state.Mu.Lock()
	if s.warmUp {
		state.Mu.Unlock()
		return false
	}
	if req.CommandID == "" && state.CallbackEvent != "" {
		state.CallbackOrdinal++
		req = req.Clone()
		req.CommandID = fmt.Sprintf("%s/entry/%d", state.CallbackEvent, state.CallbackOrdinal)
	}
	s.entrys = append(s.entrys, req)
	s.orderNum++
	state.Mu.Unlock()
	return true
}

func (s *StratJob) enqueueExit(req *ExitReq) bool {
	if s == nil || req == nil {
		return false
	}
	state := s.executionState()
	state.Mu.Lock()
	if s.warmUp {
		state.Mu.Unlock()
		return false
	}
	if req.CommandID == "" && state.CallbackEvent != "" {
		state.CallbackOrdinal++
		req = req.Clone()
		req.CommandID = fmt.Sprintf("%s/exit/%d", state.CallbackEvent, state.CallbackOrdinal)
	}
	s.exits = append(s.exits, req)
	state.Mu.Unlock()
	return true
}
