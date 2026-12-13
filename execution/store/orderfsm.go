package store

import (
	"github.com/banbox/banbot/execution/ledger"
)

// moveOrder applies an event to an order whose current state the caller already read in this transaction and
// persists the next state. It returns the effects so callers can skip or extend the persistence.
func (s *Store) MoveOrder(tx *StoreTxn, id string, from ledger.RealOrderState, ev ledger.OrderEvent, f ledger.OrderFacts) (ledger.OrderEffects, error) {
	next, fx, err := ledger.OrderStep(from, ev, f)
	if err != nil {
		return fx, err
	}
	if fx.Noop {
		return fx, nil
	}
	return fx, s.SetOrderState(tx, id, next)
}

// transitionOrder reads the order's state and applies the event.
func (s *Store) TransitionOrder(tx *StoreTxn, id string, ev ledger.OrderEvent, f ledger.OrderFacts) (ledger.OrderEffects, error) {
	row, err := tx.Repo.Order(id)
	if err != nil {
		return ledger.OrderEffects{}, err
	}
	return s.MoveOrder(tx, id, row.State, ev, f)
}
