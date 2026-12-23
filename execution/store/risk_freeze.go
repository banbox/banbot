package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const riskFreezeCheckpoint = "risk-freeze-v1"

// RiskFreeze says what froze the account and when. It describes the current freeze only while the account
// snapshot reports RiskFrozen; the record is rewritten by the next freeze and never clears the flag itself.
type RiskFreeze struct {
	SinceMS int64  `json:"since_ms"`
	Source  string `json:"source"` // id of the event that froze the account
	Reason  string `json:"reason,omitempty"`
}

// noteRiskFreeze records the cause of a freeze inside the transaction that sets it. The first cause wins:
// an account that is already frozen keeps its record.
func noteRiskFreeze(tx *StoreTxn, source, reason string, atMS int64) error {
	frozen, err := tx.Repo.AccountFrozen()
	if err != nil || frozen {
		return err
	}
	body, err := json.Marshal(RiskFreeze{SinceMS: atMS, Source: source, Reason: reason})
	if err != nil {
		return err
	}
	return tx.Repo.PutStrategyCheckpoint("account-risk", riskFreezeCheckpoint, string(body))
}

// LoadRiskFreeze reads the last freeze record (zero value when none was stored).
func (s *Store) LoadRiskFreeze(ctx context.Context) (RiskFreeze, error) {
	var rec RiskFreeze
	body, err := s.StrategyCheckpoint(ctx, "account-risk", riskFreezeCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return rec, nil
	}
	if err != nil {
		return rec, err
	}
	err = json.Unmarshal(body, &rec)
	return rec, err
}
