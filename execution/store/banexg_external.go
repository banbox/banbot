package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

// A complete order query proves its trades, not that their cash is absent from
// the imported opening balance. Historical unseen trades require manual review.
func (s *Store) ValidateExternalRecoveryBaseline(ctx context.Context, events []ExternalPositionEvent) error {
	floor, err := s.FinancialBaselineMS(ctx)
	if err != nil {
		return err
	}
	return s.Commit(ctx, func(tx *StoreTxn) error {
		for _, event := range events {
			if event.AtMS > floor {
				continue
			}
			_, _, err := tx.Repo.Event(event.ID)
			if err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					return errors.New("execution: unseen external trade predates the financial baseline; manual recovery required")
				}
				return err
			}
			// ApplyExternalPosition verifies exact immutable payload on replay.
		}
		return nil
	})
}

// FinancialBaselineMS is the time the ledger's opening balance was taken from the venue (0 without one).
func (s *Store) FinancialBaselineMS(ctx context.Context) (int64, error) {
	var floor int64
	for cursor := int64(0); ; {
		page, err := s.EventsAfter(ctx, cursor, 512)
		if err != nil || len(page) == 0 {
			return floor, err
		}
		for _, event := range page {
			if event.ID == "live-capital-bootstrap-v1" {
				var baseline ledger.CashEvent
				if err := json.Unmarshal(event.Payload, &baseline); err != nil {
					return 0, err
				}
				floor = max(floor, baseline.AtMS)
			}
		}
		cursor = page[len(page)-1].Checkpoint
	}
}

// LastReconciliationMS is the time of the newest successful reconciliation (0 when there is none): at that moment
// the ledger equalled the venue.
func (s *Store) LastReconciliationMS(ctx context.Context) (int64, error) {
	var last int64
	for cursor := int64(0); ; {
		page, err := s.EventsAfter(ctx, cursor, 512)
		if err != nil || len(page) == 0 {
			return last, err
		}
		for _, event := range page {
			if event.Kind == "ReconciliationSnapshot" {
				var r AccountReconciliation
				if err := json.Unmarshal(event.Payload, &r); err != nil {
					return 0, err
				}
				last = max(last, r.AtMS)
			}
		}
		cursor = page[len(page)-1].Checkpoint
	}
}

// EventsRecorded reports whether every external position event is already booked.
func (s *Store) EventsRecorded(ctx context.Context, events []ExternalPositionEvent) (bool, error) {
	recorded := len(events) > 0
	err := s.Commit(ctx, func(tx *StoreTxn) error {
		for _, event := range events {
			if _, _, err := tx.Repo.Event(event.ID); err != nil {
				if errors.Is(err, sql.ErrNoRows) {
					recorded = false
					return nil
				}
				return err
			}
		}
		return nil
	})
	return recorded, err
}
