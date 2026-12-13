package store

import (
	"context"
)


// recoveryOrdersAfter includes terminal and cold orders with a durable send or
// imported venue identity. Never-sent local orders have no venue history.
func (s *Store) RecoveryOrdersAfter(ctx context.Context, after string) ([]string, error) {
	var ids []string
	err := s.ReadRecord(ctx, func(tx *StoreTxn) error {
		var err error
		ids, err = tx.Repo.RecoveryOrderIDs(after, 64)
		return err
	})
	return ids, err
}
