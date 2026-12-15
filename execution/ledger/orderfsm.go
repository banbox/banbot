package ledger

import (
	"errors"
	"fmt"
)

// The real-order state machine. Every write of exec_order.state goes through orderStep: Send, Ack, Fill,
// Cancel and Recover name an OrderEvent and receive the next state plus its effects, or a typed
// *IllegalTransitionError. The table below is the only place that decides which event is legal in which
// state; persist-before-send is unchanged (Prepared is committed before the venue call, and Sending is
// committed before it as well, see OwnerExecutor.Send).
//
//	event            legal from                                        next state
//	EventSend        Prepared                                          Sending
//	EventUncertain   all but Prepared                                  Unknown
//	EventAck         all but Prepared                                  Filled if the order is fully filled;
//	                                                                   the current state when terminal;
//	                                                                   Rejected when the venue refused;
//	                                                                   Partial after fills; else Acknowledged
//	EventFill        all but Prepared, Rejected, Filled                Filled when complete; the current state
//	                                                                   for Canceled/CancelPending/Unknown; else Partial
//	EventCancelLocal Prepared                                          Canceled (nothing was sent)
//	EventCancelAsk   Acknowledged, Partial, CancelPending (retry)      CancelPending, one more attempt;
//	                 Filled, Canceled, Rejected                        unchanged, nothing to do;
//	                 Sending, Unknown are refused until queried
//	EventCanceled    all but Prepared, Rejected, Filled                Canceled (venue confirmed the end)
//	EventRepending   Sending, Acknowledged, Partial, Unknown,          CancelPending (a cancel in flight stays pending
//	                 CancelPending                                     after an unconfirmed or interleaved ack)
//	EventAbsent      Sending, Unknown, Acknowledged, CancelPending     Rejected (authoritative zero-fill absence);
//	                 Rejected                                          unchanged
//	EventReopen      Rejected                                          Unknown (an audited operator command, see
//	                                                                   order_reopen.go: a fill contradicted the
//	                                                                   rejection, the venue state is unproven)
type OrderEvent uint8

const (
	EventSend OrderEvent = iota
	EventUncertain
	EventAck
	EventFill
	EventCancelLocal
	EventCancelAsk
	EventCanceled
	EventRepending
	EventAbsent
	EventReopen
	orderEventCount
)

func (e OrderEvent) String() string {
	names := [...]string{"Send", "Uncertain", "Ack", "Fill", "CancelLocal", "CancelAsk", "Canceled", "Repending", "Absent", "Reopen"}
	if int(e) < len(names) {
		return names[e]
	}
	return fmt.Sprintf("OrderEvent(%d)", e)
}

// orderStates lists every state in table order.
var orderStates = [...]RealOrderState{OrderPrepared, OrderSending, OrderAcknowledged, OrderPartial, OrderFilled, OrderUnknown, OrderCancelPending, OrderCanceled, OrderRejected}

// OrderFacts are the inputs of the guards of a transition.
type OrderFacts struct {
	Filled   int64 // cumulative filled steps after the event (Ack, Fill)
	Total    int64 // frozen order steps
	Rejected bool  // the venue refused the submit (Ack)
}

// OrderEffects are the persistence obligations of a transition.
type OrderEffects struct {
	// Noop: the order is already where the event leads; nothing is written.
	Noop bool
	// BumpAttempt: the transition opens a new venue attempt (the caller records it before the state).
	BumpAttempt bool
}

// ErrIllegalTransition matches every *IllegalTransitionError.
var ErrIllegalTransition = errors.New("execution: illegal order transition")

// IllegalTransitionError reports an event that the state machine does not accept in the order's state.
type IllegalTransitionError struct {
	From   RealOrderState
	Event  OrderEvent
	Reason string
}

func (e *IllegalTransitionError) Error() string {
	msg := fmt.Sprintf("execution: illegal order transition: %s in state %s", e.Event, e.From)
	if e.Reason != "" {
		msg += ": " + e.Reason
	}
	return msg
}

func (e *IllegalTransitionError) Is(target error) bool { return target == ErrIllegalTransition }

func isTerminalState(s RealOrderState) bool {
	return s == OrderFilled || s == OrderCanceled || s == OrderRejected
}

// Terminal reports whether the order has ended (filled, canceled or rejected): nothing of it rests at the venue.
func (s RealOrderState) Terminal() bool { return isTerminalState(s) }

// OrderStep is the transition function: (state, event, facts) -> (next state, effects). Each event has a
// guard helper that returns the transition or the reason it is illegal in the order's state.
func OrderStep(from RealOrderState, ev OrderEvent, f OrderFacts) (RealOrderState, OrderEffects, error) {
	known := false
	for _, s := range orderStates {
		known = known || s == from
	}
	if !known {
		return illegalStep(from, ev, "unknown state")
	}
	var (
		next   RealOrderState
		eff    OrderEffects
		reason string
	)
	switch ev {
	case EventSend:
		next, eff, reason = stepSend(from)
	case EventUncertain:
		next, eff, reason = stepUncertain(from)
	case EventAck:
		next, eff, reason = stepAck(from, f)
	case EventFill:
		next, eff, reason = stepFill(from, f)
	case EventCancelLocal:
		next, eff, reason = stepCancelLocal(from)
	case EventCancelAsk:
		next, eff, reason = stepCancelAsk(from)
	case EventCanceled:
		next, eff, reason = stepCanceled(from)
	case EventRepending:
		next, eff, reason = stepRepending(from)
	case EventAbsent:
		next, eff, reason = stepAbsent(from)
	case EventReopen:
		next, eff, reason = stepReopen(from)
	default:
		reason = "unknown event"
	}
	if reason != "" {
		return illegalStep(from, ev, reason)
	}
	return next, eff, nil
}

func illegalStep(from RealOrderState, ev OrderEvent, reason string) (RealOrderState, OrderEffects, error) {
	return from, OrderEffects{}, &IllegalTransitionError{From: from, Event: ev, Reason: reason}
}

func stepSend(from RealOrderState) (RealOrderState, OrderEffects, string) {
	if from == OrderPrepared {
		return OrderSending, OrderEffects{BumpAttempt: true}, ""
	}
	return from, OrderEffects{}, "only a prepared order can be sent"
}

func stepUncertain(from RealOrderState) (RealOrderState, OrderEffects, string) {
	if from == OrderPrepared {
		return from, OrderEffects{}, "an unsent order has no uncertain outcome"
	}
	return OrderUnknown, OrderEffects{}, ""
}

func stepAck(from RealOrderState, f OrderFacts) (RealOrderState, OrderEffects, string) {
	switch {
	case from == OrderPrepared:
		return from, OrderEffects{}, "an unsent order cannot be acknowledged"
	case f.Filled == f.Total:
		return OrderFilled, OrderEffects{}, ""
	case isTerminalState(from):
		return from, OrderEffects{}, ""
	case f.Rejected:
		return OrderRejected, OrderEffects{}, ""
	case f.Filled > 0:
		return OrderPartial, OrderEffects{}, ""
	}
	return OrderAcknowledged, OrderEffects{}, ""
}

func stepFill(from RealOrderState, f OrderFacts) (RealOrderState, OrderEffects, string) {
	switch {
	case from == OrderPrepared || from == OrderRejected:
		return from, OrderEffects{}, "fill for unsent/rejected order"
	case from == OrderFilled:
		return from, OrderEffects{}, "order is already filled"
	case f.Filled == f.Total:
		return OrderFilled, OrderEffects{}, ""
	case from == OrderCanceled || from == OrderCancelPending || from == OrderUnknown:
		return from, OrderEffects{}, ""
	}
	return OrderPartial, OrderEffects{}, ""
}

func stepCancelLocal(from RealOrderState) (RealOrderState, OrderEffects, string) {
	if from == OrderPrepared {
		return OrderCanceled, OrderEffects{}, ""
	}
	return from, OrderEffects{}, "only an unsent order is cancelled locally"
}

func stepCancelAsk(from RealOrderState) (RealOrderState, OrderEffects, string) {
	switch from {
	case OrderFilled, OrderCanceled, OrderRejected:
		return from, OrderEffects{Noop: true}, ""
	case OrderAcknowledged, OrderPartial, OrderCancelPending:
		return OrderCancelPending, OrderEffects{BumpAttempt: true}, ""
	case OrderPrepared:
		return from, OrderEffects{}, "an unsent order is cancelled locally"
	}
	return from, OrderEffects{}, "query uncertain order before cancellation"
}

func stepCanceled(from RealOrderState) (RealOrderState, OrderEffects, string) {
	if from == OrderPrepared || from == OrderRejected || from == OrderFilled {
		return from, OrderEffects{}, "order cannot end as cancelled from here"
	}
	return OrderCanceled, OrderEffects{}, ""
}

func stepRepending(from RealOrderState) (RealOrderState, OrderEffects, string) {
	if from == OrderSending || from == OrderAcknowledged || from == OrderPartial || from == OrderUnknown || from == OrderCancelPending {
		return OrderCancelPending, OrderEffects{}, ""
	}
	return from, OrderEffects{}, "only an open order can be restored to cancel pending"
}

func stepAbsent(from RealOrderState) (RealOrderState, OrderEffects, string) {
	switch from {
	case OrderRejected:
		return OrderRejected, OrderEffects{Noop: true}, ""
	case OrderSending, OrderUnknown, OrderAcknowledged, OrderCancelPending:
		return OrderRejected, OrderEffects{}, ""
	}
	return from, OrderEffects{}, "absence closes only a sent zero-fill order"
}

func stepReopen(from RealOrderState) (RealOrderState, OrderEffects, string) {
	if from == OrderRejected {
		return OrderUnknown, OrderEffects{}, ""
	}
	return from, OrderEffects{}, "only a rejected order can be reopened"
}
