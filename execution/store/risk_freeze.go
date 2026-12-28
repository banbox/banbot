package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
)

const (
	riskFreezeCheckpoint = "risk-freeze-v1"
	riskLiftCheckpoint   = "risk-lift-v1"
)

// RiskLift counts how often a risk freeze of the account was lifted, and when last. The count orders commands
// against the lifts without comparing clocks: a command carries the count its sender read before building it
// (ledger.AccountSnapshot.RiskLifts), and a smaller count than the stored one means a freeze was lifted since.
type RiskLift struct {
	Count    uint64 `json:"count"`
	LiftedMS int64  `json:"lifted_ms"`
}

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

// noteRiskLift counts the lift of a freeze inside the transaction that clears it; an account that is not frozen
// has nothing to lift.
func noteRiskLift(tx *StoreTxn, atMS int64) error {
	frozen, err := tx.Repo.AccountFrozen()
	if err != nil || !frozen {
		return err
	}
	lift, err := riskLiftIn(tx)
	if err != nil {
		return err
	}
	body, err := json.Marshal(RiskLift{Count: lift.Count + 1, LiftedMS: atMS})
	if err != nil {
		return err
	}
	return tx.Repo.PutStrategyCheckpoint("account-risk", riskLiftCheckpoint, string(body))
}

func riskLiftIn(tx *StoreTxn) (RiskLift, error) {
	var lift RiskLift
	body, err := tx.Repo.StrategyCheckpoint("account-risk", riskLiftCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return lift, nil
	}
	if err != nil {
		return lift, err
	}
	err = json.Unmarshal([]byte(body), &lift)
	return lift, err
}

// LoadRiskLift reads the lift record (zero value while no freeze was ever lifted).
func (s *Store) LoadRiskLift(ctx context.Context) (RiskLift, error) {
	var lift RiskLift
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		var err error
		lift, err = riskLiftIn(tx)
		return err
	})
	return lift, err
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
