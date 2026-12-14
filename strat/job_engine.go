package strat

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/strathooks"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

// JobEngine is the engine-facing kernel of a StratJob: the per-bar steps that read the job's unexported state (data
// hub, fundamentals views, event tracker, reusable event). Strategy code never holds one; strat/engine drives it
// through Kernel, which needs the token only this module can mint (the zero JobEngine holds no job). The registries,
// execution bookkeeping, rotation and batch handling live in strat/engine. StratJob itself exports only the
// author-facing surface (see facets.go).
type JobEngine struct{ job *StratJob }

// Kernel returns the engine-facing kernel of a job. The token is minted only by code of this module and a zero or
// forged one panics (see package strathooks), which keeps the kernel, and through it the exchange handle, off the
// values strategy authors can obtain.
func Kernel(s *StratJob, tok strathooks.Token) JobEngine {
	tok.Require()
	return JobEngine{s}
}

// Local returns the per-job value stored under key, creating it with mk on first use. Packages built on the SDK
// (strat/kit) keep their per-job state here. A job is owned by one goroutine, but mk may run twice when readers
// race; the first stored value wins.
func Local(s *StratJob, key any, mk func() any) any { return s.local(key, mk) }

// Bars returns the bar record of a job, created on first use (the engine feeds it on every bar).
func Bars(s *StratJob) *BarHistory { return s.barHistory() }

// IsWarmUp reports whether the job is in its warm-up state (read under the execution lock).
func (e JobEngine) IsWarmUp() bool { return e.job.IsWarmUp() }

// Job returns the underlying job.
func (e JobEngine) Job() *StratJob { return e.job }

// DrainOrderRequests atomically takes the pending entry and exit requests.
func (e JobEngine) DrainOrderRequests() ([]*EnterReq, []*ExitReq) {
	s := e.job
	if s == nil {
		return nil, nil
	}
	state := s.executionState()
	state.Mu.Lock()
	enters, exits := s.entrys, s.exits
	s.entrys, s.exits = nil, nil
	state.Mu.Unlock()
	return enters, exits
}

// HoldRollEntry holds an entry built by RollEntryRequest like RollEntry does, unless the job already holds one
// with the same command identity.
func (e JobEngine) HoldRollEntry(req *EnterReq) {
	s := e.job
	if s == nil || req == nil {
		return
	}
	state := s.executionState()
	state.Mu.Lock()
	defer state.Mu.Unlock()
	for _, held := range state.RollHeld {
		if held.CommandID != "" && held.CommandID == req.CommandID {
			return
		}
	}
	state.RollHeld = append(state.RollHeld, req)
}

// WantsEvents reports whether the strategy has an OnEvent callback.
func (e JobEngine) WantsEvents() bool { return e.job.wantsEvents() }

// QueueEvent keeps an event produced outside the bar callbacks until the job's next delivery point.
func (e JobEngine) QueueEvent(evt *Event) { e.job.queueEvent(evt) }

// ExecutionSnapshot is a coherent, short-lived view of a job's mutable
// execution state. The order pointers are borrowed; the slices themselves are
// copied so callers can inspect them after the job advances to the next bar.
type ExecutionSnapshot struct {
	IsWarmUp           bool
	MaxOpenLong        int
	MaxOpenShort       int
	LongOrders         []*ormo.InOutOrder
	ShortOrders        []*ormo.InOutOrder
	EnteredNum         int
	OrderNum           int
	Entrys             []*EnterReq
	Exits              []*ExitReq
	PairRemovalPending bool
}

// ExecutionSnapshot returns a coherent copy of the job's mutable execution
// state. Returned order/request slices are independent from the job slice
// headers, while their elements remain owned by the order manager/strategy.
func (e JobEngine) ExecutionSnapshot() ExecutionSnapshot {
	s := e.job
	if s == nil {
		return ExecutionSnapshot{}
	}
	state := s.executionState()
	state.Mu.Lock()
	snapshot := ExecutionSnapshot{
		IsWarmUp:           s.warmUp,
		MaxOpenLong:        s.maxOpenLong,
		MaxOpenShort:       s.maxOpenShort,
		LongOrders:         append([]*ormo.InOutOrder(nil), s.longOrders...),
		ShortOrders:        append([]*ormo.InOutOrder(nil), s.shortOrders...),
		EnteredNum:         s.enteredNum,
		OrderNum:           s.orderNum,
		Entrys:             append([]*EnterReq(nil), s.entrys...),
		Exits:              append([]*ExitReq(nil), s.exits...),
		PairRemovalPending: state.PairRemovalPending,
	}
	state.Mu.Unlock()
	return snapshot
}

// DeliverAdjEvent hands a data-layer adjustment event to the job (see State.ApplyAdjEvent).
func (e JobEngine) DeliverAdjEvent(adj *orm.AdjEvent) { e.job.deliverAdjEvent(adj) }

// InitDataHub gives the job its data hub, sized for the job's strategy and runtime.
func (e JobEngine) InitDataHub() { e.job.DataHub = newJobDataHub(e.job) }

// RaiseDataHubCache raises the hub's cache floor to what the job's strategy and runtime need.
func (e JobEngine) RaiseDataHubCache() {
	if s := e.job; s.DataHub != nil {
		s.DataHub.raiseMinCache(s.defaultDataHubLimit())
	}
}

// ReplaceDerived replaces the derived streams of the job by those of subs (none clears them) and reports whether
// the job has any.
func (e JobEngine) ReplaceDerived(subs []*DataSub) bool {
	var derived *derivedJobSubs
	for _, sub := range subs {
		if bound, ok := sub.Derived.(*DerivedSubscription); ok {
			if derived == nil {
				derived = &derivedJobSubs{make(map[string]*DerivedSubscription), make(map[string]bool)}
			}
			derived.byDeclaration[bound.declarationID] = bound
		}
	}
	if derived != nil {
		for _, sub := range subs {
			if sub.Hidden {
				derived.hidden[sub.Key().String()] = true
			}
		}
	}
	e.job.derivedSubs.Store(derived)
	return derived != nil
}

// CurrentPrice is the last price of the job's instrument on a side (core order side, "" = the last trade), 0 when
// the runtime has no price.
func (e JobEngine) CurrentPrice(side string) float64 { return e.job.currentPrice(side) }

// EnqueueEntry and EnqueueExit queue a request exactly like OpenOrder / CloseOrders do after their admission checks.
func (e JobEngine) EnqueueEntry(req *EnterReq) bool { return e.job.enqueueEntry(req) }
func (e JobEngine) EnqueueExit(req *ExitReq) bool   { return e.job.enqueueExit(req) }

// AdvanceFin moves the job's fundamentals views to time tMS (see SetData).
func (e JobEngine) AdvanceFin(tMS int64, warmUp bool) { e.job.advanceFin(tMS, warmUp) }

// FinViews is the number of fundamentals views the job bound (0 for a job without any); FinUnbound reports whether
// the job shares the empty state of jobs without fundamentals.
func (e JobEngine) FinViews() int {
	if e.job.fin == nil {
		return 0
	}
	return len(e.job.fin.views)
}
func (e JobEngine) FinUnbound() bool { return e.job.fin == finNone }
func (e JobEngine) FinBound() bool   { return e.job.fin != nil }

// Flags reports the fast-path flags settled by the first SetData: whether the job is bound and has OnEvent.
func (e JobEngine) Flags() (bound, events bool) {
	f := e.job.flags.Load()
	return f&jobFlagBound != 0, f&jobFlagEvents != 0
}

// Planning reports whether the job belongs to a PlanJob.
func (e JobEngine) Planning() bool { return e.job.planning() }

// QueuedEvents is the number of events waiting for the job's next delivery point.
func (e JobEngine) QueuedEvents() int {
	e.job.ev.mu.Lock()
	defer e.job.ev.mu.Unlock()
	return len(e.job.ev.queue)
}

// ResetFacts drops the cached rule view of the job.
func (e JobEngine) ResetFacts() { e.job.facts = jobFacts{} }

// EffectiveExchange and EffectiveSymbols are the exchange and catalog the job resolves through, with the
// host's fallbacks applied.
func (e JobEngine) EffectiveExchange() banexg.Venue       { return e.job.effectiveExchange() }
func (e JobEngine) EffectiveSymbols() *ormCatalog.Catalog { return e.job.effectiveSymbols() }

// ResolveRef resolves a reference symbol the way RefKlineSub does (ensure creates a missing instrument).
func (e JobEngine) ResolveRef(symbol string, ensure bool) *orm.Instrument {
	return e.job.resolveRefExSymbol(symbol, ensure)
}

// NewEvent resets and returns the job's reusable OnData payload.
func (e JobEngine) NewEvent(role DataRole, fields *DataFields, ins *orm.Instrument, env *ta.BarEnv) *DataEvent {
	return e.job.event(role, fields, ins, env)
}

// RuntimeConfig is the full runtime configuration the job reads its stake and bar-order settings from (nil when
// none is bound). Engine-only: it holds secrets.
func (e JobEngine) RuntimeConfig() *config.Config {
	if e.job == nil || e.job.Strat == nil {
		return nil
	}
	return e.job.Strat.runtimeConfigFor(e.job)
}

// Exec returns the job's execution state (lock and request-queue bookkeeping, see ExecState).
func (e JobEngine) Exec() *ExecState { return e.job.executionState() }

// Host returns the engine host the job is bound to, nil when unbound.
func (e JobEngine) Host() Host { return e.job.host() }

// Runtime returns the context the job is bound to (the zero value when unbound).
func (e JobEngine) Runtime() Runtime { return e.job.runtime() }

// SetRuntime publishes the context of the job. An unchanged context allocates nothing: the trader rebinds on every
// bar.
func (e JobEngine) SetRuntime(rt Runtime) { e.job.setRuntime(rt) }

// BarHistory returns the bar record of the job, created on first use (InitBar feeds it).
func (e JobEngine) BarHistory() *BarHistory { return e.job.barHistory() }

// Local returns the per-job value stored under key, creating it with mk on first use. Packages built on the SDK
// (strat/kit) keep their per-job state here. A job is owned by one goroutine, but mk may run twice when readers
// race; the first stored value wins.
func (e JobEngine) Local(key any, mk func() any) any { return e.job.local(key, mk) }

// RebindMarket attaches the runtime's price state and market clock to the job; an unchanged context allocates nothing.
func (e JobEngine) RebindMarket(prices *marketstate.PriceState, clock *btime.ClockState) {
	e.job.rebindMarket(prices, clock)
}
