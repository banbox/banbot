package strat

import (
	"slices"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// The methods below are the engine's writers and readers of the job's execution state (order lists, counters,
// request queues, open limits). Every one runs under ExecState.Mu so callbacks and request admission see a coherent
// view; strat/engine wraps them as engine.Job methods.

// SetWarmUp switches the warm-up state of the job.
func (e JobEngine) SetWarmUp(value bool) {
	s := e.job
	if s == nil {
		return
	}
	state := s.executionState()
	state.Mu.Lock()
	s.warmUp = value
	state.Mu.Unlock()
}

// PendingEntryCount is the number of queued entry requests.
func (e JobEngine) PendingEntryCount() int {
	s := e.job
	if s == nil {
		return 0
	}
	state := s.executionState()
	state.Mu.Lock()
	num := len(s.entrys)
	state.Mu.Unlock()
	return num
}

// SetOpenLimits sets the effective open limits: 0 for any number, -1 to disable that direction.
func (e JobEngine) SetOpenLimits(long, short int) {
	s := e.job
	if s == nil {
		return
	}
	state := s.executionState()
	state.Mu.Lock()
	s.maxOpenLong, s.maxOpenShort = long, short
	state.Mu.Unlock()
}

// SetOrderCounts sets the unfinished and entered order counters.
func (e JobEngine) SetOrderCounts(orderNum, enteredNum int) {
	s := e.job
	if s == nil {
		return
	}
	state := s.executionState()
	state.Mu.Lock()
	s.orderNum, s.enteredNum = orderNum, enteredNum
	state.Mu.Unlock()
}

// OrderCounts returns the number of unfinished and of entered orders.
func (e JobEngine) OrderCounts() (orderNum, enteredNum int) {
	s := e.job
	if s == nil {
		return 0, 0
	}
	state := s.executionState()
	state.Mu.Lock()
	orderNum, enteredNum = s.orderNum, s.enteredNum
	state.Mu.Unlock()
	return orderNum, enteredNum
}

// AddOrderCount adds delta to the unfinished order counter.
func (e JobEngine) AddOrderCount(delta int) {
	s := e.job
	if s == nil || delta == 0 {
		return
	}
	state := s.executionState()
	state.Mu.Lock()
	s.orderNum += delta
	state.Mu.Unlock()
}

// SetProjectedOrders publishes shared-ledger compatibility membership under the same lock used by callback
// snapshots and request admission.
func (e JobEngine) SetProjectedOrders(long, short []*ormo.InOutOrder) {
	s := e.job
	if s == nil {
		return
	}
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	s.longOrders = append([]*ormo.InOutOrder(nil), long...)
	s.shortOrders = append([]*ormo.InOutOrder(nil), short...)
	s.orderNum = len(long) + len(short)
	s.enteredNum = 0
	for _, od := range append(append([]*ormo.InOutOrder(nil), long...), short...) {
		if od.Enter != nil && od.Enter.Filled > 0 {
			s.enteredNum++
		}
	}
}

// QueuedExits lists the exit requests that wait to be processed, without taking them. The requests are read only.
func (e JobEngine) QueuedExits() []*ExitReq {
	s := e.job
	if s == nil {
		return nil
	}
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	return slices.Clone(s.exits)
}

// DropEntryRequests takes the queued entry requests without exits.
func (e JobEngine) DropEntryRequests() []*EnterReq {
	s := e.job
	if s == nil {
		return nil
	}
	state := s.executionState()
	state.Mu.Lock()
	enters := s.entrys
	s.entrys = nil
	state.Mu.Unlock()
	return enters
}

// FinishOrderProcessing atomically releases the active drain only when no request is waiting. A producer can
// enqueue while the processor is deciding whether its queue is empty; checking and clearing the flag under the
// same mutex closes that hand-off race. It returns false when the caller must run another drain iteration.
func (e JobEngine) FinishOrderProcessing() bool {
	s := e.job
	if s == nil {
		return true
	}
	state := s.executionState()
	state.Mu.Lock()
	if len(s.entrys) > 0 || len(s.exits) > 0 {
		state.Mu.Unlock()
		return false
	}
	state.Processing = false
	state.Mu.Unlock()
	return true
}

// CheckMS is the time of the last signal processing (set by InitBar), 13-digit milliseconds.
func (e JobEngine) CheckMS() int64 {
	s := e.job
	if s == nil {
		return 0
	}
	state := s.executionState()
	state.Mu.Lock()
	ms := s.checkMS
	state.Mu.Unlock()
	return ms
}

// LastBarEndMS returns the bar end recorded by InitBar for off-callback readers.
func (e JobEngine) LastBarEndMS() int64 {
	s := e.job
	if s == nil {
		return 0
	}
	state := s.executionState()
	state.Mu.Lock()
	last := s.lastBarMS
	state.Mu.Unlock()
	return last
}

// TakeRollEntries moves the held roll entries into the entry requests and reports whether there were any; the
// order manager then places them with ProcessOrders.
func (e JobEngine) TakeRollEntries() bool {
	s := e.job
	if s == nil {
		return false
	}
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	if len(state.RollHeld) == 0 {
		return false
	}
	for _, req := range state.RollHeld {
		s.entrys = append(s.entrys, req)
		s.orderNum++
	}
	state.RollHeld = nil
	return true
}

// RescaleLevels multiplies the price levels the job holds by ratio: the best prices tracked per order and the
// prices of entry and exit requests not yet handed to the order manager. Distances (StopLossVal, TakeProfitVal,
// ladder Val) scale too; rates do not.
func (e JobEngine) RescaleLevels(ratio float64) {
	s := e.job
	if s == nil || ratio <= 0 || ratio == 1 {
		return
	}
	for id, price := range s.tpMaxs {
		s.tpMaxs[id] = price * ratio
	}
	for _, req := range s.entrys {
		if req == nil {
			continue
		}
		req.Limit *= ratio
		req.Stop *= ratio
		req.CrossedStop *= ratio
		req.StopLossVal *= ratio
		req.StopLoss *= ratio
		req.StopLossLimit *= ratio
		req.ActivationPrice *= ratio
		req.TakeProfitVal *= ratio
		req.TakeProfit *= ratio
		req.TakeProfitLimit *= ratio
		for i := range req.TakeProfits {
			req.TakeProfits[i].Price *= ratio
			req.TakeProfits[i].Val *= ratio
			req.TakeProfits[i].Limit *= ratio
		}
	}
	for _, req := range s.exits {
		if req != nil {
			req.Limit *= ratio
		}
	}
}

// SetRequests replaces the queued entry and exit requests (the engine hands the drained slices back to reuse their
// capacity; tests stage requests with it).
func (e JobEngine) SetRequests(entries []*EnterReq, exits []*ExitReq) {
	s := e.job
	if s == nil {
		return
	}
	state := s.executionState()
	state.Mu.Lock()
	s.entrys, s.exits = entries, exits
	state.Mu.Unlock()
}

// SetLastBarEndMS records the end time of the previous bar (InitBar does it on every bar; tests stage it).
func (e JobEngine) SetLastBarEndMS(ms int64) {
	s := e.job
	if s == nil {
		return
	}
	state := s.executionState()
	state.Mu.Lock()
	s.lastBarMS = ms
	state.Mu.Unlock()
}

// SetOrderExtreme records the best price reached by an order (the reference of its drawdown exit).
func (e JobEngine) SetOrderExtreme(orderID int64, price float64) {
	s := e.job
	if s == nil {
		return
	}
	state := s.executionState()
	state.Mu.Lock()
	if s.tpMaxs == nil {
		s.tpMaxs = make(map[int64]float64)
	}
	s.tpMaxs[orderID] = price
	state.Mu.Unlock()
}

// OrderExtreme returns the best price recorded for an order, 0 when none.
func (e JobEngine) OrderExtreme(orderID int64) float64 {
	s := e.job
	if s == nil {
		return 0
	}
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	return s.tpMaxs[orderID]
}

// SubmitEnter queues a prebuilt entry request: the engine ingress of remote commands, roll hand-offs, the batch
// rebalancer, script intents and tests. Strategy code uses StratJob.Enter, which builds the same request from options.
func (e JobEngine) SubmitEnter(req *EnterReq) *errs.Error { return e.job.submitEnter(req) }

// Refusal is the reason code of an entry request that OpenOrder refused without an error (the request was not
// queued, the strategy receives EvtOrderRejected); "" when it was not refused.
func (e JobEngine) Refusal(req *EnterReq) string { return req.refusal }

// SubmitExit queues a prebuilt exit request (see SubmitEnter); strategy code uses StratJob.Exit.
func (e JobEngine) SubmitExit(req *ExitReq) *errs.Error { return e.job.submitExit(req) }
