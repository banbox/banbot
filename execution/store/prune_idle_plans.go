package store

import (
	"context"
	"database/sql"
)

// IdleTickPlanPrefix is the identity prefix of a plan prepared by an autonomous pending tick
// (account.PendingTickPlanID).
const IdleTickPlanPrefix = "pending-tick-"

// pruneBatch bounds the rows one pruning transaction deletes, so a store that old builds grew by one plan per tick
// is cleaned in short write transactions instead of one that holds the write lock for minutes.
const pruneBatch = 2000

// PruneIdleTickPlans deletes the history old builds stored for every pending tick of a resting order: tick plans
// that carry no intent and no order, and the per-plan identity records ("target-revision:<plan>") of tick plans
// that do not exist (no plan was needed). It returns the number of plans deleted.
//
// What stays, and why recovery needs it: the latest plan (the carried targets of the next plan are read from
// it), every plan an order or intent refers to (order recovery reads the plan of an order, the foreign keys
// forbid dropping it), the identity records of those plans, and everything that is not a tick plan. A deleted
// plan was never replayed: tick identities contain the decision time, so no later request repeats them.
// Memory stores hold nothing across a restart and need no pruning. The pages the prune frees are given back to
// the file system before it returns (store_space.go).
func (s *Store) PruneIdleTickPlans(ctx context.Context) (int, error) {
	if s.Db == nil {
		return 0, nil
	}
	total := 0
	for {
		deleted := 0
		err := s.Transaction(ctx, func(tx *sql.Tx) error {
			result, err := tx.ExecContext(ctx, `DELETE FROM exec_plan WHERE account=?1 AND id IN (
WITH used(id) AS (SELECT plan_id FROM exec_order WHERE account=?1 UNION SELECT plan_id FROM exec_virtual_intent WHERE account=?1 UNION SELECT plan_id FROM exec_plan_intent WHERE account=?1)
SELECT id FROM exec_plan WHERE account=?1 AND substr(id,1,13)=?2
 AND sequence<(SELECT max(sequence) FROM exec_plan WHERE account=?1)
 AND id NOT IN (SELECT id FROM used) ORDER BY sequence LIMIT ?3)`, s.AccountID, IdleTickPlanPrefix, pruneBatch)
			if err != nil {
				return err
			}
			n, err := result.RowsAffected()
			deleted = int(n)
			return err
		})
		if err != nil {
			return total, err
		}
		total += deleted
		if deleted < pruneBatch {
			break
		}
	}
	for {
		var deleted int64
		err := s.Transaction(ctx, func(tx *sql.Tx) error {
			result, err := tx.ExecContext(ctx, `DELETE FROM exec_checkpoint WHERE rowid IN (
SELECT c.rowid FROM exec_checkpoint c WHERE c.account=?1 AND c.kind='strategy' AND substr(c.name,1,29)='target-revision:'||?2
 AND NOT EXISTS (SELECT 1 FROM exec_plan p WHERE p.account=c.account AND p.id=substr(c.name,17)) LIMIT ?3)`, s.AccountID, IdleTickPlanPrefix, pruneBatch)
			if err != nil {
				return err
			}
			deleted, err = result.RowsAffected()
			return err
		})
		if err != nil {
			return total, err
		}
		if deleted < pruneBatch {
			break
		}
	}
	if total > 0 {
		s.drainSpace(ctx) // the freed pages go back to the file system, in bounded slices
	}
	return total, nil
}
