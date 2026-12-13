package store

import (
	"context"
	"errors"

	"github.com/banbox/banbot/execution/ledger"
)


// StrategyCheckpointsAfter reads a bounded lexical page within one strategy
// and exact prefix. Callers requiring a fixed snapshot hold account ownership
// while choosing their output boundary; each page reads only committed state.
func (s *Store) StrategyCheckpointsAfter(ctx context.Context, strategy ledger.StrategyID, prefix, afterName string, limit int) ([]StrategyCheckpoint, error) {
	if !ledger.CanonicalID(string(strategy)) || !ledger.CanonicalID(prefix) || limit <= 0 {
		return nil, errors.New("execution: strategy, prefix and positive checkpoint page limit required")
	}
	var result []StrategyCheckpoint
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		rows, err := tx.Repo.StrategyCheckpointPage(strategy, prefix, afterName, limit)
		if err != nil {
			return err
		}
		for _, row := range rows {
			result = append(result, StrategyCheckpoint{Strategy: strategy, Name: row.Name, Payload: []byte(row.Payload)})
		}
		return nil
	})
	return result, err
}
