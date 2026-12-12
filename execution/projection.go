package execution

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

type CommittedEvent struct {
	ID         string
	Kind       string
	Checkpoint int64
	Payload    json.RawMessage
	Ledger     []LedgerEntry
}

type OrderStateEvent struct {
	OrderID          string
	ExchangeID       string
	ClientID         string
	State            RealOrderState
	Allocations      []FillAllocation
	AllocationFilled map[string]int64
	FilledSteps      int64
	Attempt          int64
	Generation       uint64
}

// EventsAfter reads committed source events in their persisted account order.
// Projection consumers resume from their cursor and deduplicate by event ID;
// replay does not invoke adapters or create new intents.
func (s *Store) EventsAfter(ctx context.Context, checkpoint int64, limit int) ([]CommittedEvent, error) {
	if checkpoint < 0 || limit < 1 || limit > 10000 {
		return nil, errors.New("execution: invalid projection range")
	}
	var events []CommittedEvent
	err := s.commit(ctx, func(tx *storeTxn) error {
		rows, err := tx.repo.CommittedEvents(checkpoint, limit)
		if err != nil {
			return err
		}
		for _, r := range rows {
			events = append(events, CommittedEvent{ID: r.ID, Kind: r.Kind, Checkpoint: r.Checkpoint, Payload: json.RawMessage(r.Payload)})
		}
		for n := range events {
			postings, err := tx.repo.EventPostings(events[n].ID)
			if err != nil {
				return err
			}
			for _, p := range postings {
				events[n].Ledger = append(events[n].Ledger, LedgerEntry{ID: p.ID, EventID: p.EventID, Kind: p.Kind, Strategy: p.Strategy, Lot: p.Lot, QuantityDelta: p.Quantity, CashDelta: p.Cash, Fee: p.Fee, RealizedPnL: p.Realized, AtMS: p.AtMS})
			}
		}
		return nil
	})
	return events, err
}

func (s *Store) ProjectionCursor(ctx context.Context, name string) (int64, error) {
	if !canonicalID(name) {
		return 0, errors.New("execution: invalid projection identity")
	}
	var cursor int64
	err := s.commit(ctx, func(tx *storeTxn) (err error) {
		cursor, err = tx.repo.Projection(name)
		if errors.Is(err, sql.ErrNoRows) {
			return nil
		}
		return err
	})
	return cursor, err
}
func (s *Store) AdvanceProjection(ctx context.Context, name string, checkpoint int64) error {
	if !canonicalID(name) || checkpoint < 0 {
		return errors.New("execution: invalid projection cursor")
	}
	return s.commit(ctx, func(tx *storeTxn) error {
		latest, err := tx.repo.AccountCheckpoint()
		if err != nil {
			return err
		}
		if checkpoint > latest {
			return errors.New("execution: projection cannot advance beyond committed events")
		}
		previous, err := tx.repo.Projection(name)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if checkpoint < previous {
			return errors.New("execution: projection cursor regressed")
		}
		err = tx.repo.PutProjection(name, checkpoint)
		return err
	})
}
