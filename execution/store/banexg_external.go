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
	var floor int64
	for cursor := int64(0); ; {
		page, err := s.EventsAfter(ctx, cursor, 512)
		if err != nil {
			return err
		}
		if len(page) == 0 {
			break
		}
		for _, event := range page {
			switch {
			case event.ID == "live-capital-bootstrap-v1":
				var baseline ledger.CashEvent
				if err := json.Unmarshal(event.Payload, &baseline); err != nil {
					return err
				}
				floor = max(floor, baseline.AtMS)
			case event.Kind == "LegacyMigration":
				var baseline LegacyMigration
				if err := json.Unmarshal(event.Payload, &baseline); err != nil {
					return err
				}
				floor = max(floor, baseline.VenueSnapshot.AtMS)
			}
		}
		cursor = page[len(page)-1].Checkpoint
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
