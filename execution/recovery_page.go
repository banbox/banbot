package execution

import "context"

// recoveryOrdersAfter includes terminal and cold orders with a durable send or
// imported venue identity. Never-sent local orders have no venue history.
func (s *Store) recoveryOrdersAfter(ctx context.Context, after string) ([]string, error) {
	var ids []string
	err := s.commit(ctx, func(tx *storeTxn) error {
		var err error
		ids, err = tx.repo.RecoveryOrderIDs(after, 64)
		return err
	})
	return ids, err
}
