package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)

const StrategyWriterCheckpoint = "strategy-writer:v1"

type StrategyWriterState struct {
	Epoch    uint64
	Sequence uint64
	Revision uint64
}

func (s *Store) StrategyWriter(ctx context.Context, strategy ledger.StrategyID) (StrategyWriterState, error) {
	var state StrategyWriterState
	body, err := s.StrategyCheckpoint(ctx, strategy, StrategyWriterCheckpoint)
	if errors.Is(err, sql.ErrNoRows) {
		return state, nil
	}
	if err == nil {
		err = json.Unmarshal(body, &state)
	}
	return state, err
}
