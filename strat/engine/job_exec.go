package engine

import (
	"reflect"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/internal/strathooks"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg/errs"
)

// Job is the engine's view of one strategy job: a value wrapper (no allocation) whose methods drive the job's
// execution bookkeeping, bar delivery and roll hand-off. Strategy code never sees it; the engine and its callers
// (biz, runtime, opt, data) obtain it with Of.
type Job struct{ *strat.StratJob }

// Of returns the engine view of a job.
func Of(job *strat.StratJob) Job { return Job{job} }

// Eng returns the kernel of the job (the unexported per-bar state read by the data hub, events and fundamentals).
func (e Job) Eng() strat.JobEngine { return strat.Kernel(e.StratJob, strathooks.Token{}) }

// IsWarmUpState reports whether the job is in its warm-up state.
func (e Job) IsWarmUpState() bool { return e.Eng().IsWarmUp() }

// BindOrderProcessor installs the execution callback once during composition.
func (s *State) BindOrderProcessor(owner any, account string, process strat.FuncProcessOrders) *errs.Error {
	value := reflect.ValueOf(owner)
	if !value.IsValid() || value.Kind() != reflect.Pointer || value.IsNil() || process == nil {
		return errs.NewMsg(core.ErrBadConfig, "order processor owner and callback are required")
	}
	s.runtimeBindMu.Lock()
	defer s.runtimeBindMu.Unlock()
	if s.orderProcessor == nil {
		s.orderProcessor = process
		s.orderProcessorOwner = owner
		s.orderProcessorAccount = account
	} else if s.orderProcessorOwner != owner || s.orderProcessorAccount != account {
		return errs.NewMsg(core.ErrBadConfig, "strategy order processor belongs to another runtime account registry")
	}
	return nil
}

// OrderProcessorBindingsMatch verifies the composition root's account registry.
func (s *State) OrderProcessorBindingsMatch(owner any, account string) bool {
	s.runtimeBindMu.Lock()
	defer s.runtimeBindMu.Unlock()
	return s.orderProcessor != nil && s.orderProcessorOwner == owner && s.orderProcessorAccount == account
}

// ProcessRuntimeOrders reports whether this job belongs to an explicit runtime.
// Runtime jobs never fall back to a process-wide account with the same name.
func (e Job) ProcessRuntimeOrders() ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error, bool) {
	s := e.StratJob
	if s == nil {
		return nil, nil, nil, false
	}
	rt := Of(s).Eng().Runtime()
	state, _ := rt.Host.(*State)
	if state == nil {
		if rt.Core != nil || rt.Clock != nil || rt.Prices != nil || (s.Strat != nil && s.Strat.RuntimeExplicit()) {
			return nil, nil, errs.NewMsg(core.ErrBadConfig, "job runtime strategy state is not bound"), true
		}
		return nil, nil, nil, false
	}
	state.runtimeBindMu.Lock()
	process := state.orderProcessor
	state.runtimeBindMu.Unlock()
	if process == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "job runtime order processor is not bound"), true
	}
	entered, exited, err := process(s)
	return entered, exited, err, true
}

// WithOrderEvent supplies stable provenance for actions queued by a callback.
// The manager serializes callbacks; user code runs outside the queue mutex.
func (e Job) WithOrderEvent(eventID string, callback func()) {
	state := e.Exec()
	state.Mu.Lock()
	previous, ordinal := state.CallbackEvent, state.CallbackOrdinal
	state.CallbackEvent, state.CallbackOrdinal = eventID, 0
	state.Mu.Unlock()
	defer func() {
		state.Mu.Lock()
		state.CallbackEvent, state.CallbackOrdinal = previous, ordinal
		state.Mu.Unlock()
	}()
	callback()
}

// ExecutionSnapshot returns a coherent copy of the job's mutable execution state.
func (e Job) ExecutionSnapshot() strat.ExecutionSnapshot { return e.Eng().ExecutionSnapshot() }

func (e Job) SetWarmUp(value bool) {
	s := e.StratJob
	if s == nil {
		return
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	s.IsWarmUp = value
	state.Mu.Unlock()
}

func (e Job) PendingEntryCount() int {
	s := e.StratJob
	if s == nil {
		return 0
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	num := len(s.Entrys)
	state.Mu.Unlock()
	return num
}

func (e Job) SetOpenLimits(long, short int) {
	s := e.StratJob
	if s == nil {
		return
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	s.MaxOpenLong, s.MaxOpenShort = long, short
	state.Mu.Unlock()
}

func (e Job) SetPairRemovalPending(value bool) {
	s := e.StratJob
	if s == nil {
		return
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	state.PairRemovalPending = value
	state.Mu.Unlock()
}

func (e Job) PairRemovalPending() bool {
	s := e.StratJob
	if s == nil {
		return false
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	pending := state.PairRemovalPending
	state.Mu.Unlock()
	return pending
}

func (e Job) SetOrderCounts(orderNum, enteredNum int) {
	s := e.StratJob
	if s == nil {
		return
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	s.OrderNum, s.EnteredNum = orderNum, enteredNum
	state.Mu.Unlock()
}

// SetProjectedOrders publishes shared-ledger compatibility membership under
// the same lock used by callback snapshots and request admission.
func (e Job) SetProjectedOrders(long, short []*ormo.InOutOrder) {
	s := e.StratJob
	if s == nil {
		return
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	s.LongOrders = append([]*ormo.InOutOrder(nil), long...)
	s.ShortOrders = append([]*ormo.InOutOrder(nil), short...)
	s.OrderNum = len(long) + len(short)
	s.EnteredNum = 0
	for _, od := range append(append([]*ormo.InOutOrder(nil), long...), short...) {
		if od.Enter != nil && od.Enter.Filled > 0 {
			s.EnteredNum++
		}
	}
}

func (e Job) AddOrderCount(delta int) {
	s := e.StratJob
	if s == nil || delta == 0 {
		return
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	s.OrderNum += delta
	state.Mu.Unlock()
}

// DrainOrderRequests atomically takes pending requests. Processing and
// callbacks happen after the lock is released, so a callback can safely queue
// another request for the next loop iteration.
func (e Job) DrainOrderRequests() ([]*strat.EnterReq, []*strat.ExitReq) {
	return e.Eng().DrainOrderRequests()
}

func (e Job) DropEntryRequests() []*strat.EnterReq {
	s := e.StratJob
	if s == nil {
		return nil
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	enters := s.Entrys
	s.Entrys = nil
	state.Mu.Unlock()
	return enters
}

// BeginOrderProcessing starts the job-owned order drain, serializing concurrent order-event and bar-triggered
// processing for one job. A recursive ProcessOrders call from OnOrderChange returns immediately; the owning loop
// drains requests queued by that callback before it releases the flag. A false result means a concurrent/recursive
// caller should let the active drain loop pick up any newly queued requests.
func (e Job) BeginOrderProcessing() bool {
	s := e.StratJob
	if s == nil {
		return false
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	if state.Processing {
		state.Mu.Unlock()
		return false
	}
	state.Processing = true
	state.Mu.Unlock()
	return true
}

// EndOrderProcessing releases the job-owned order drain started by BeginOrderProcessing.
func (e Job) EndOrderProcessing() {
	s := e.StratJob
	if s == nil {
		return
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	state.Processing = false
	state.Mu.Unlock()
}

// FinishOrderProcessing atomically releases the active drain only when no request is waiting. A producer can
// enqueue while the processor is deciding whether its queue is empty; checking and clearing the flag under the
// same mutex closes that hand-off race. It returns false when the caller must run another drain iteration.
func (e Job) FinishOrderProcessing() bool {
	s := e.StratJob
	if s == nil {
		return true
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	if len(s.Entrys) > 0 || len(s.Exits) > 0 {
		state.Mu.Unlock()
		return false
	}
	state.Processing = false
	state.Mu.Unlock()
	return true
}

// HoldRollEntry holds a roll entry until the new contract has a price (see StratJob.RollEntry).
func (e Job) HoldRollEntry(req *strat.EnterReq) { e.Eng().HoldRollEntry(req) }

// BindRuntimeMarket attaches the runtime's price state and market clock to a job. The trader rebinds on every
// bar: an unchanged context allocates nothing.
func (e Job) BindRuntimeMarket(prices *marketstate.PriceState, clock *btime.ClockState) {
	e.Eng().RebindMarket(prices, clock)
}

// BindRuntimeState attaches the explicit state used by strategy callbacks.
func (e Job) BindRuntimeState(state *State, coreState *core.State, clock *btime.ClockState) {
	s := e.StratJob
	if s == nil {
		return
	}
	next := Of(s).Eng().Runtime()
	next.Core, next.Clock = coreState, clock
	if state != nil {
		next.Host = state
		if next.Symbols == nil {
			next.Symbols = state.Symbols
		}
		if next.Exchange == nil {
			next.Exchange = state.exchangeOf(s.Ins)
		}
		if s.Strat != nil && s.Strat.Name != "" {
			if s.Strat.Policy != nil && s.Strat.Policy.RefineTF != nil {
				state.setStrategyRefineDefault(s.Strat.Name, s.Strat.Policy.RefineTF)
			} else if !s.Strat.RefineTF.IsZero() {
				state.setStrategyRefineDefault(s.Strat.Name, s.Strat.RefineTF.Selector())
			}
		}
	} else {
		next.Host = nil
	}
	Of(s).Eng().SetRuntime(next)
}

// OpenOrdersSnapshot returns this job account's runtime-owned order view.
func (e Job) OpenOrdersSnapshot() ([]*ormo.InOutOrder, bool) {
	s := e.StratJob
	state := jobStateOf(s)
	if s == nil || state == nil {
		return nil, false
	}
	return state.OpenOrdersSnapshot(s.Account)
}

// Exec returns the job's execution state.
func (e Job) Exec() *strat.ExecState { return e.Eng().Exec() }

// Host returns the engine host the job is bound to, nil when unbound.
func (e Job) Host() strat.Host { return e.Eng().Host() }

// Runtime returns the context the job is bound to.
func (e Job) Runtime() strat.Runtime { return e.Eng().Runtime() }

// SetRuntime publishes the context of the job.
func (e Job) SetRuntime(rt strat.Runtime) { e.Eng().SetRuntime(rt) }

// JobKey returns the key of the job inside a side-input subscription.
func (e Job) JobKey() strat.JobKey {
	key := strat.JobKey{}
	s := e.StratJob
	if s == nil {
		return key
	}
	if s.Strat != nil {
		key.Strat = s.Strat.Name
	}
	if s.Ins != nil {
		key.Sid = s.Ins.ID
	}
	key.TF = s.TimeFrame
	return key
}

// LastBarEndMS returns the bar end recorded by InitBar for off-callback readers.
func (e Job) LastBarEndMS() int64 {
	s := e.StratJob
	if s == nil {
		return 0
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	last := s.LastBarMS
	state.Mu.Unlock()
	return last
}

// OrderCounts returns the number of unfinished and of entered orders.
func (e Job) OrderCounts() (orderNum, enteredNum int) {
	s := e.StratJob
	if s == nil {
		return 0, 0
	}
	state := Of(s).Eng().Exec()
	state.Mu.Lock()
	orderNum, enteredNum = s.OrderNum, s.EnteredNum
	state.Mu.Unlock()
	return orderNum, enteredNum
}
