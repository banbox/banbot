package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/startfail"
)

var ErrPolicyCancellationRecoveryRequired = startfail.Sentinel("policy_cancellation_recovery_required", "execution: accepted policy cancellation requires authoritative recovery")

const PolicyCancellationActive = "policy-cancel-active:v1"

const PolicyCancellationAccount ledger.StrategyID = "execution-policy-cancellation"

type HubPolicyEntriesCancel struct {
	ID               string
	Strategy         ledger.StrategyID
	StrategyEpoch    uint64
	StrategySequence uint64
	Instruments      []string
}

type PolicyCancellationRecord struct {
	ID      string
	Hash    [32]byte
	Done    bool
	Request HubPolicyEntriesCancel
}

func (s *Store) RequireNoAccountPolicyCancellation(ctx context.Context, executing string) error {
	body, err := s.StrategyCheckpoint(ctx, PolicyCancellationAccount, PolicyCancellationActive)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var record PolicyCancellationRecord
	if err := json.Unmarshal(body, &record); err != nil {
		return err
	}
	if !record.Done && (executing == "" || executing != record.ID) {
		return ErrPolicyCancellationRecoveryRequired
	}
	return nil
}

func (s *Store) RequireNoPolicyCancellation(ctx context.Context, strategy ledger.StrategyID) error {
	body, err := s.StrategyCheckpoint(ctx, strategy, PolicyCancellationActive)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return err
	}
	var record PolicyCancellationRecord
	if err := json.Unmarshal(body, &record); err != nil {
		return err
	}
	if !record.Done {
		return ErrPolicyCancellationRecoveryRequired
	}
	return nil
}
