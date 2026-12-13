package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

func (s *Store) attemptIdentity(orderID string, number int64, phase ledger.AttemptPhase) string {
	return "attempt-" + ledger.RebalanceID(s.AccountID, "/", orderID, "/", number, "/", phase)
}

func (s *Store) LegacyAttemptIdentity(orderID string, number int64, phase ledger.AttemptPhase) string {
	return "attempt-" + LegacyRebalanceID(s.AccountID, "/", orderID, "/", number, "/", phase)
}

func (s *Store) RecordOrderAttempt(tx *StoreTxn, attempt ledger.OrderAttempt) error {
	if !ledger.CanonicalID(attempt.OrderID) || attempt.Number <= 0 || attempt.AtMS < 0 || attempt.Kind != ledger.SubmitAttempt && attempt.Kind != ledger.CancelAttempt && attempt.Kind != ledger.RecoveryAttempt || attempt.Phase != ledger.AttemptStarted && attempt.Phase != ledger.AttemptResult && attempt.Phase != ledger.AttemptImported {
		return errors.New("execution: invalid order attempt audit")
	}
	body, err := ledger.Payload(attempt)
	if err != nil {
		return err
	}
	id := s.attemptIdentity(attempt.OrderID, attempt.Number, attempt.Phase)
	if attempt.Phase == ledger.AttemptResult {
		id += "-" + ledger.RebalanceID(body)
	}
	legacyID := s.LegacyAttemptIdentity(attempt.OrderID, attempt.Number, attempt.Phase)
	if attempt.Phase == ledger.AttemptResult {
		legacyID += "-" + LegacyRebalanceID(body)
	}
	if oldKind, oldBody, err := tx.Repo.Event(legacyID); err == nil {
		if oldKind != "OrderAttempt" || oldBody != body {
			return errors.New("execution: legacy attempt identity reused with different fact")
		}
		id = legacyID
	} else if !errors.Is(err, sql.ErrNoRows) {
		return err
	}
	fresh, err := s.RecordEvent(tx, id, "OrderAttempt", body)
	if err != nil || !fresh {
		return err
	}
	return s.CommitAccountEvent(tx, id, dnum.Zero, nil)
}

func (s *Store) readAttempt(tx *StoreTxn, orderID string, number int64, phase ledger.AttemptPhase) (ledger.OrderAttempt, error) {
	var attempt ledger.OrderAttempt
	kind, body, err := tx.Repo.Event(s.attemptIdentity(orderID, number, phase))
	if errors.Is(err, sql.ErrNoRows) {
		kind, body, err = tx.Repo.Event(s.LegacyAttemptIdentity(orderID, number, phase))
	}
	if err != nil {
		return attempt, err
	}
	if kind != "OrderAttempt" {
		return attempt, errors.New("execution: attempt identity belongs to another event")
	}
	err = json.Unmarshal([]byte(body), &attempt)
	return attempt, err
}

func (s *Store) RecordAttemptResult(tx *StoreTxn, orderID string, number int64, result string) error {
	order, err := s.ReadOrder(tx.ctx, tx, orderID)
	if err != nil {
		return err
	}
	if number < 0 {
		number = order.Attempt
	}
	if number == 0 {
		return nil
	}
	attempt, err := s.readAttempt(tx, orderID, number, ledger.AttemptStarted)
	if errors.Is(err, sql.ErrNoRows) {
		attempt, err = s.readAttempt(tx, orderID, number, ledger.AttemptImported)
	}
	if errors.Is(err, sql.ErrNoRows) {
		// Legacy genesis may contain an attempt highwater without old audit rows.
		// Preserve that gap explicitly rather than inventing a submit timestamp.
		attempt = ledger.OrderAttempt{OrderID: orderID, Number: number, Kind: ledger.RecoveryAttempt, Generation: order.Generation}
	} else if err != nil {
		return err
	}
	attempt.Phase, attempt.Result = ledger.AttemptResult, result
	return s.RecordOrderAttempt(tx, attempt)
}

func (s *Store) OrderAttempts(ctx context.Context, orderID string) ([]ledger.OrderAttempt, error) {
	if !ledger.CanonicalID(orderID) {
		return nil, errors.New("execution: invalid order audit identity")
	}
	var attempts []ledger.OrderAttempt
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		bodies, err := tx.Repo.AttemptEvents(orderID)
		if err != nil {
			return err
		}
		for _, body := range bodies {
			var attempt ledger.OrderAttempt
			if err := json.Unmarshal([]byte(body), &attempt); err != nil {
				return err
			}
			if attempt.OrderID == orderID {
				attempts = append(attempts, attempt)
			}
		}
		return nil
	})
	return attempts, err
}
