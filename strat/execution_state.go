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
	// PairRemovalPending marks a job whose pair is being rotated out.
	PairRemovalPending bool
	// RollHeld are the roll entries held until the new contract has a price.
	RollHeld []*EnterReq

	peakEquity float64
	bars       atomic.Pointer[BarHistory]
	locals     sync.Map
}

// Exec returns the job's execution state.
func (s *StratJob) Exec() *ExecState { return s.executionState() }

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

// LastBarEndMS returns the bar end recorded by InitBar for off-callback readers.
func (s *StratJob) LastBarEndMS() int64 {
	if s == nil {
		return 0
	}
	state := s.executionState()
	state.Mu.Lock()
	last := s.LastBarMS
	state.Mu.Unlock()
	return last
}

func (s *StratJob) IsWarmUpState() bool {
	if s == nil {
		return false
	}
	state := s.executionState()
	state.Mu.Lock()
	warmup := s.IsWarmUp
	state.Mu.Unlock()
	return warmup
}

func (s *StratJob) OrderCounts() (orderNum, enteredNum int) {
	if s == nil {
		return 0, 0
	}
	state := s.executionState()
	state.Mu.Lock()
	orderNum, enteredNum = s.OrderNum, s.EnteredNum
	state.Mu.Unlock()
	return orderNum, enteredNum
}

func (s *StratJob) enqueueEntry(req *EnterReq) bool {
	if s == nil || req == nil {
		return false
	}
	state := s.executionState()
	state.Mu.Lock()
	if s.IsWarmUp {
		state.Mu.Unlock()
		return false
	}
	if req.CommandID == "" && state.CallbackEvent != "" {
		state.CallbackOrdinal++
		req = req.Clone()
		req.CommandID = fmt.Sprintf("%s/entry/%d", state.CallbackEvent, state.CallbackOrdinal)
	}
	s.Entrys = append(s.Entrys, req)
	s.OrderNum++
	state.Mu.Unlock()
	return true
}

func (s *StratJob) enqueueExit(req *ExitReq) bool {
	if s == nil || req == nil {
		return false
	}
	state := s.executionState()
	state.Mu.Lock()
	if s.IsWarmUp {
		state.Mu.Unlock()
		return false
	}
	if req.CommandID == "" && state.CallbackEvent != "" {
		state.CallbackOrdinal++
		req = req.Clone()
		req.CommandID = fmt.Sprintf("%s/exit/%d", state.CallbackEvent, state.CallbackOrdinal)
	}
	s.Exits = append(s.Exits, req)
	state.Mu.Unlock()
	return true
}
