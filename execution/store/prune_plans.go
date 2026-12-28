package store

import (
	"context"
	"database/sql"
	"os"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// IdleTickPlanPrefix is the identity prefix of a plan prepared by an autonomous pending tick
// (account.PendingTickPlanID).
const IdleTickPlanPrefix = "pending-tick-"

// PlanHistoryKeepEnv overrides how many superseded plans without an order an account database keeps
// (DefaultPlanHistoryKeep); a negative number keeps them all.
const PlanHistoryKeepEnv = "BANBOT_PLAN_HISTORY_KEEP"

// DefaultPlanHistoryKeep is enough to trace the recent decisions of an account.
const DefaultPlanHistoryKeep = 500

// PlanHistoryKeep is the retention in force.
func PlanHistoryKeep() int {
	text := os.Getenv(PlanHistoryKeepEnv)
	if text == "" {
		return DefaultPlanHistoryKeep
	}
	keep, err := strconv.Atoi(text)
	if err != nil {
		log.Warn("execution: "+PlanHistoryKeepEnv+" is not a number, using the default", zap.Int("keep", DefaultPlanHistoryKeep))
		return DefaultPlanHistoryKeep
	}
	return keep
}

// pruneBatch bounds the rows one pruning transaction deletes (a plan can be hundreds of KB and its foreign keys are
// checked), so that a database grown by older builds is cleaned in short write transactions that the sending path
// waits behind for a fraction of a second at most.
const pruneBatch = 50

// identityBatch bounds one delete of identity records, which are small.
const identityBatch = 500

// openPruneBudget bounds how long opening an account spends pruning; the rest is left to the periodic run.
const openPruneBudget = 5 * time.Second

// prunablePlans selects the superseded plans that nothing refers to, beyond the newest ones retained: ?1 is the
// account, ?2 the latest sequence, ?3 the latest sequence minus the retention. A tick plan without any intent says
// nothing and is not retained at all (older builds stored one per tick). Only identities whose repetition is answered
// elsewhere are listed: a tick identity contains its decision time, a command is answered by its receipt, which is
// written with the plan. Every other plan (factor and strategy revisions) is kept: the plan itself is their
// idempotency record.
const prunablePlans = `WITH used(id) AS (
SELECT plan_id FROM exec_order WHERE account=?1
UNION SELECT plan_id FROM exec_virtual_intent WHERE account=?1
UNION SELECT COALESCE(json_extract(payload,'$.PlanID'),'') FROM exec_event WHERE account=?1 AND kind='InternalFill')
SELECT id FROM exec_plan WHERE account=?1 AND sequence<?2
 AND (sequence<?3 OR substr(id,1,13)='pending-tick-' AND NOT EXISTS(SELECT 1 FROM exec_plan_intent m WHERE m.account=?1 AND m.plan_id=exec_plan.id))
 AND (substr(id,1,13)='pending-tick-' OR substr(id,1,16)='pending-command-' OR substr(id,1,17)='time-series-exit-')
 AND id NOT IN (SELECT id FROM used) ORDER BY sequence`

// PruneSupersededPlans bounds the decision history of an account database: of the superseded tick and command plans
// that no order, intent origin or internal match refers to, only those within the newest keep sequences survive,
// and tick plans without an intent not even those (keep < 0: nothing is pruned). It deletes their plan memberships
// and per-plan identity records with them and returns the number of plans deleted.
//
// What stays, and why recovery needs it: the latest plan (the carried targets of the next plan are read from it),
// every plan an order refers to (order recovery and fill accounting read the plan of an order), the origin plan of
// every intent, and everything that is not a tick or command plan. A deleted plan is never asked for again: an
// exit or pending command retried after its plan was superseded is answered from its receipt, and only the latest
// plan resumes sends. A superseded plan cannot gain a reference (orders and matches are made against the latest
// one), and the foreign keys would refuse the delete if it did. Memory stores hold nothing across a restart and need
// no pruning. The pages the prune frees are given back to the file system before it returns (store_space.go).
func (s *Store) PruneSupersededPlans(ctx context.Context, keep int) (int, error) {
	return s.prunePlans(ctx, ctx, keep)
}

// PruneAtOpen is the prune of opening an account, bounded in time so that a database grown by an older build does
// not delay the start; the periodic run finishes it.
func (s *Store) PruneAtOpen(ctx context.Context) (int, error) {
	budget, cancel := context.WithTimeout(ctx, openPruneBudget)
	defer cancel()
	return s.prunePlans(ctx, budget, PlanHistoryKeep())
}

// prunePlans is PruneSupersededPlans, stopping between two batches once budget is done: the batch in progress and
// the reclaim run on ctx.
func (s *Store) prunePlans(ctx, budget context.Context, keep int) (int, error) {
	if s.Db == nil || keep < 0 {
		return 0, nil
	}
	ids, err := s.prunableIDs(ctx, keep)
	if err != nil {
		return 0, err
	}
	total := 0
	for chunk := range slices.Chunk(ids, pruneBatch) {
		if budget.Err() != nil {
			break
		}
		args := []any{s.AccountID}
		for _, id := range chunk {
			args = append(args, id)
		}
		list := strings.Repeat(",?", len(chunk))[1:]
		err := s.Transaction(ctx, func(tx *sql.Tx) error {
			// memberships first: they reference the plan, they do not make it needed
			if _, err := tx.ExecContext(ctx, "DELETE FROM exec_plan_intent WHERE account=? AND plan_id IN ("+list+")", args...); err != nil {
				return err
			}
			_, err := tx.ExecContext(ctx, "DELETE FROM exec_plan WHERE account=? AND id IN ("+list+")", args...)
			return err
		})
		if err != nil {
			return total, err
		}
		total += len(chunk)
	}
	if budget.Err() == nil {
		if err := s.pruneIdentityOrphans(ctx); err != nil {
			return total, err
		}
	}
	if total > 0 {
		s.drainSpace(ctx) // the freed pages go back to the file system, in bounded slices
	}
	return total, nil
}

func (s *Store) prunableIDs(ctx context.Context, keep int) (ids []string, err error) {
	err = s.Transaction(ctx, func(tx *sql.Tx) error {
		var latest sql.NullInt64
		if err := tx.QueryRowContext(ctx, "SELECT max(sequence) FROM exec_plan WHERE account=?1", s.AccountID).Scan(&latest); err != nil || !latest.Valid {
			return err
		}
		rows, err := tx.QueryContext(ctx, prunablePlans, s.AccountID, latest.Int64, latest.Int64-int64(keep))
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var id string
			if err := rows.Scan(&id); err != nil {
				return err
			}
			ids = append(ids, id)
		}
		return rows.Err()
	})
	return ids, err
}

// pruneIdentityOrphans drops the identity records of tick and command plans that are not stored. The records are
// written with their plan, so an absent plan was pruned or never stored; a command is answered by its own receipt.
// One scan collects them, then they are deleted in batches.
func (s *Store) pruneIdentityOrphans(ctx context.Context) error {
	var rowids []any
	err := s.Transaction(ctx, func(tx *sql.Tx) error {
		rows, err := tx.QueryContext(ctx, `SELECT c.rowid FROM exec_checkpoint c WHERE c.account=?1 AND c.kind='strategy'
 AND (substr(c.name,1,29)='target-revision:pending-tick-' OR substr(c.name,1,32)='target-revision:pending-command-' OR substr(c.name,1,33)='target-revision:time-series-exit-')
 AND NOT EXISTS (SELECT 1 FROM exec_plan p WHERE p.account=c.account AND p.id=substr(c.name,17))`, s.AccountID)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var rowid int64
			if err := rows.Scan(&rowid); err != nil {
				return err
			}
			rowids = append(rowids, rowid)
		}
		return rows.Err()
	})
	if err != nil {
		return err
	}
	for chunk := range slices.Chunk(rowids, identityBatch) {
		err := s.Transaction(ctx, func(tx *sql.Tx) error {
			_, err := tx.ExecContext(ctx, "DELETE FROM exec_checkpoint WHERE rowid IN ("+strings.Repeat(",?", len(chunk))[1:]+")", chunk...)
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}
