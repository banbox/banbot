package execution

import (
	"errors"
	"testing"
)

// wantStep is one expected cell of the transition table: the next state, or "" for an illegal pair.
type wantStep struct {
	next RealOrderState
	noop bool
	bump bool
}

// TestOrderStepTable asserts every state x event pair against the documented rules (orderfsm.go) for a
// partially filled, a completely filled and a rejected-submit fact set.
func TestOrderStepTable(t *testing.T) {
	const P, S, A, Pt, F, U, CP, C, R = OrderPrepared, OrderSending, OrderAcknowledged, OrderPartial, OrderFilled, OrderUnknown, OrderCancelPending, OrderCanceled, OrderRejected
	all := orderStates[:]

	expect := map[OrderEvent]map[RealOrderState]wantStep{}
	set := func(ev OrderEvent, from RealOrderState, w wantStep) {
		if expect[ev] == nil {
			expect[ev] = map[RealOrderState]wantStep{}
		}
		expect[ev][from] = w
	}
	set(EventSend, P, wantStep{next: S, bump: true})
	for _, s := range all {
		if s != P {
			set(EventUncertain, s, wantStep{next: U})
		}
	}
	set(EventCancelLocal, P, wantStep{next: C})
	for _, s := range []RealOrderState{F, C, R} {
		set(EventCancelAsk, s, wantStep{next: s, noop: true})
	}
	for _, s := range []RealOrderState{A, Pt, CP} {
		set(EventCancelAsk, s, wantStep{next: CP, bump: true})
	}
	for _, s := range []RealOrderState{S, A, Pt, U, CP} {
		set(EventRepending, s, wantStep{next: CP})
	}
	for _, s := range all {
		if s != P && s != R && s != F {
			set(EventCanceled, s, wantStep{next: C})
		}
	}
	for _, s := range []RealOrderState{S, U, A, CP} {
		set(EventAbsent, s, wantStep{next: R})
	}
	set(EventAbsent, R, wantStep{next: R, noop: true})
	set(EventReopen, R, wantStep{next: U})

	partial := OrderFacts{Filled: 4, Total: 10}
	for ev := OrderEvent(0); ev < orderEventCount; ev++ {
		for _, from := range all {
			w, legal := expect[ev][from]
			// Ack and Fill depend on the facts and are checked separately below.
			if ev == EventAck || ev == EventFill {
				continue
			}
			next, fx, err := orderStep(from, ev, partial)
			if !legal {
				var ill *IllegalTransitionError
				if !errors.As(err, &ill) || !errors.Is(err, ErrIllegalTransition) || ill.From != from || ill.Event != ev {
					t.Errorf("%s in %s must be illegal, got %v %v", ev, from, next, err)
				}
				continue
			}
			if err != nil || next != w.next || fx.Noop != w.noop || fx.BumpAttempt != w.bump {
				t.Errorf("%s in %s = %s %+v %v, want %+v", ev, from, next, fx, err, w)
			}
		}
	}

	// Ack: Prepared illegal; complete -> Filled; terminal stays; refusal -> Rejected; fills -> Partial; else Acknowledged.
	for _, from := range all {
		check := func(f OrderFacts, want RealOrderState) {
			t.Helper()
			next, _, err := orderStep(from, EventAck, f)
			if from == P {
				if !errors.Is(err, ErrIllegalTransition) {
					t.Errorf("Ack in Prepared must be illegal: %v", err)
				}
				return
			}
			if err != nil || next != want {
				t.Errorf("Ack %+v in %s = %s %v, want %s", f, from, next, err, want)
			}
		}
		keep := func(def RealOrderState) RealOrderState {
			if isTerminalState(from) {
				return from
			}
			return def
		}
		check(OrderFacts{Filled: 10, Total: 10}, F)
		check(OrderFacts{Filled: 10, Total: 10, Rejected: true}, F)
		check(OrderFacts{Total: 10, Rejected: true}, keep(R))
		check(OrderFacts{Filled: 3, Total: 10}, keep(Pt))
		check(OrderFacts{Total: 10}, keep(A))
	}
	// Fill: unsent/rejected/filled illegal; complete -> Filled; Canceled/CancelPending/Unknown keep; else Partial.
	for _, from := range all {
		for _, f := range []OrderFacts{{Filled: 10, Total: 10}, {Filled: 3, Total: 10}} {
			next, _, err := orderStep(from, EventFill, f)
			switch {
			case from == P || from == R || from == F:
				if !errors.Is(err, ErrIllegalTransition) {
					t.Errorf("Fill in %s must be illegal: %v", from, err)
				}
			case f.Filled == f.Total:
				if err != nil || next != F {
					t.Errorf("Fill complete in %s = %s %v", from, next, err)
				}
			case from == C || from == CP || from == U:
				if err != nil || next != from {
					t.Errorf("Fill partial in %s = %s %v, want to keep", from, next, err)
				}
			default:
				if err != nil || next != Pt {
					t.Errorf("Fill partial in %s = %s %v, want Partial", from, next, err)
				}
			}
		}
	}

	if _, _, err := orderStep("Bogus", EventSend, partial); !errors.Is(err, ErrIllegalTransition) {
		t.Error("unknown state accepted")
	}
	if _, _, err := orderStep(OrderPrepared, orderEventCount, partial); !errors.Is(err, ErrIllegalTransition) {
		t.Error("unknown event accepted")
	}
}
