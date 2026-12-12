package execution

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

// orderStep is the transition function: (state, event, facts) -> (next state, effects).
func orderStep(from RealOrderState, ev OrderEvent, f OrderFacts) (RealOrderState, OrderEffects, error) {
	illegal := func(reason string) (RealOrderState, OrderEffects, error) {
		return from, OrderEffects{}, &IllegalTransitionError{From: from, Event: ev, Reason: reason}
	}
	known := false
	for _, s := range orderStates {
		known = known || s == from
	}
	if !known {
		return illegal("unknown state")
	}
	switch ev {
	case EventSend:
		if from == OrderPrepared {
			return OrderSending, OrderEffects{BumpAttempt: true}, nil
		}
		return illegal("only a prepared order can be sent")
	case EventUncertain:
		if from == OrderPrepared {
			return illegal("an unsent order has no uncertain outcome")
		}
		return OrderUnknown, OrderEffects{}, nil
	case EventAck:
		switch {
		case from == OrderPrepared:
			return illegal("an unsent order cannot be acknowledged")
		case f.Filled == f.Total:
			return OrderFilled, OrderEffects{}, nil
		case isTerminalState(from):
			return from, OrderEffects{}, nil
		case f.Rejected:
			return OrderRejected, OrderEffects{}, nil
		case f.Filled > 0:
			return OrderPartial, OrderEffects{}, nil
		}
		return OrderAcknowledged, OrderEffects{}, nil
	case EventFill:
		switch {
		case from == OrderPrepared || from == OrderRejected:
			return illegal("fill for unsent/rejected order")
		case from == OrderFilled:
			return illegal("order is already filled")
		case f.Filled == f.Total:
			return OrderFilled, OrderEffects{}, nil
		case from == OrderCanceled || from == OrderCancelPending || from == OrderUnknown:
			return from, OrderEffects{}, nil
		}
		return OrderPartial, OrderEffects{}, nil
	case EventCancelLocal:
		if from == OrderPrepared {
			return OrderCanceled, OrderEffects{}, nil
		}
		return illegal("only an unsent order is cancelled locally")
	case EventCancelAsk:
		switch from {
		case OrderFilled, OrderCanceled, OrderRejected:
			return from, OrderEffects{Noop: true}, nil
		case OrderAcknowledged, OrderPartial, OrderCancelPending:
			return OrderCancelPending, OrderEffects{BumpAttempt: true}, nil
		case OrderPrepared:
			return illegal("an unsent order is cancelled locally")
		}
		return illegal("query uncertain order before cancellation")
	case EventCanceled:
		if from == OrderPrepared || from == OrderRejected || from == OrderFilled {
			return illegal("order cannot end as cancelled from here")
		}
		return OrderCanceled, OrderEffects{}, nil
	case EventRepending:
		if from == OrderSending || from == OrderAcknowledged || from == OrderPartial || from == OrderUnknown || from == OrderCancelPending {
			return OrderCancelPending, OrderEffects{}, nil
		}
		return illegal("only an open order can be restored to cancel pending")
	case EventAbsent:
		switch from {
		case OrderRejected:
			return OrderRejected, OrderEffects{Noop: true}, nil
		case OrderSending, OrderUnknown, OrderAcknowledged, OrderCancelPending:
			return OrderRejected, OrderEffects{}, nil
		}
		return illegal("absence closes only a sent zero-fill order")
	case EventReopen:
		if from == OrderRejected {
			return OrderUnknown, OrderEffects{}, nil
		}
		return illegal("only a rejected order can be reopened")
	}
	return illegal("unknown event")
}

// moveOrder applies an event to an order whose current state the caller already read in this transaction and
// persists the next state. It returns the effects so callers can skip or extend the persistence.
func (s *Store) moveOrder(tx *storeTxn, id string, from RealOrderState, ev OrderEvent, f OrderFacts) (OrderEffects, error) {
	next, fx, err := orderStep(from, ev, f)
	if err != nil {
		return fx, err
	}
	if fx.Noop {
		return fx, nil
	}
	return fx, s.setOrderState(tx, id, next)
}

// transitionOrder reads the order's state and applies the event.
func (s *Store) transitionOrder(tx *storeTxn, id string, ev OrderEvent, f OrderFacts) (OrderEffects, error) {
	row, err := tx.repo.Order(id)
	if err != nil {
		return OrderEffects{}, err
	}
	return s.moveOrder(tx, id, row.State, ev, f)
}
