package sched

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

// InsertMaintenanceTask inserts a task row inside tx and acquires its execution lease before the
// caller's commit publishes the ID. The commit callback runs after the lease is held; if it fails
// the lease is released.
func (s *Scheduler) InsertMaintenanceTask(ctx context.Context, tx *sql.Tx, params ormu.AddTaskParams, commit func(int64) error) (*ormu.Task, *Lease, error) {
	task, err := ormu.New(tx).AddTask(ctx, params)
	if err != nil {
		return nil, nil, err
	}
	lease, err := s.Acquire(task.ID)
	if err != nil {
		return nil, nil, err
	}
	if err := commit(task.ID); err != nil {
		lease.Close()
		return nil, nil, err
	}
	return task, lease, nil
}

// Recover runs before HTTP or stdio accepts requests: it migrates legacy stored arguments, marks
// running rows whose executor is gone as interrupted and queues the waiting backtests whose process
// is gone. A live process (or a subprocess outliving its supervisor) retains its leases, so rows
// still owned at startup are rechecked in the background until their owners let go.
func (s *Scheduler) Recover() error {
	if err := s.migrate(); err != nil {
		return err
	}
	active, err := s.recoverRows(s.deps.Ctx, nil)
	if err != nil {
		return err
	}
	orphans, queued, err := s.adoptQueued(s.deps.Ctx, nil)
	if err != nil {
		return err
	}
	if len(active) == 0 && len(queued) == 0 && len(orphans) == 0 {
		return nil
	}
	s.deps.Wg.Go(func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			// The dispatcher may not be started yet, so queueing happens here and not in Recover.
			for _, orphan := range orphans {
				if !s.push(orphan.task, orphan.lease) {
					return
				}
			}
			orphans = nil
			if len(active) == 0 && len(queued) == 0 {
				return
			}
			select {
			case <-s.deps.Ctx.Done():
				return
			case <-ticker.C:
			}
			// An empty, non-nil slice keeps recoverRows from rescanning rows this process started.
			if len(active) > 0 {
				next, err := s.recoverRows(s.deps.Ctx, active)
				if err != nil {
					if s.deps.Ctx.Err() == nil {
						s.logger().Warn("recheck task execution", zap.Error(err))
					}
				} else {
					active = next
				}
			}
			if len(queued) > 0 {
				found, next, err := s.adoptQueued(s.deps.Ctx, queued)
				if err != nil {
					if s.deps.Ctx.Err() == nil {
						s.logger().Warn("recheck queued backtests", zap.Error(err))
					}
				} else {
					orphans, queued = found, next
				}
			}
		}
	})
	return nil
}

// migrate rewrites task rows persisted by older versions to the current argument form.
func (s *Scheduler) migrate() error {
	_, conn, err := s.deps.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	n, migrateErr := tasks.MigrateLegacyArgs(s.deps.Ctx, conn.DB)
	if migrateErr != nil {
		return migrateErr
	}
	if n > 0 {
		s.logger().Info("migrated legacy backtest task args", zap.Int("rows", n))
	}
	return nil
}

func (s *Scheduler) recoverRows(ctx context.Context, active []int64) ([]int64, error) {
	_, conn, openErr := s.deps.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	if err := tasks.EnsureStatusLog(ctx, conn.DB); err != nil {
		return nil, err
	}
	if active == nil {
		rows, err := conn.QueryContext(ctx, `SELECT id FROM task WHERE status=? AND mode IN `+tasks.RecoverableModes, ormu.BtStatusRunning)
		if err != nil {
			return nil, err
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, err
			}
			active = append(active, id)
		}
		if err := rows.Close(); err != nil {
			return nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	var pending []int64
	for _, id := range active {
		lease, err := s.Acquire(id)
		if errors.Is(err, ErrExecuting) {
			pending = append(pending, id)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("check task %d executor: %w", id, err)
		}
		_, err = conn.ExecContext(ctx, `UPDATE task SET status=? WHERE id=? AND status=? AND mode IN `+tasks.RecoverableModes,
			tasks.StatusInterrupted, id, ormu.BtStatusRunning)
		lease.Close()
		if err != nil {
			return nil, err
		}
	}
	return pending, nil
}

type orphan struct {
	task  *ormu.Task
	lease *Lease
}

// adoptQueued leases the waiting backtest rows (the given IDs, or all of them when ids is nil) that
// no live process holds, and returns the IDs still owned elsewhere. Only the lease holder can queue
// a row, and the dispatcher still moves it to running conditionally, so it runs once.
func (s *Scheduler) adoptQueued(ctx context.Context, ids []int64) (found []orphan, owned []int64, err error) {
	qu, conn, openErr := s.deps.Conn()
	if openErr != nil {
		return nil, nil, openErr
	}
	defer conn.Close()
	if ids == nil {
		rows, err := conn.QueryContext(ctx, `SELECT id FROM task WHERE mode=? AND status=? ORDER BY id`, tasks.ModeBacktest, ormu.BtStatusInit)
		if err != nil {
			return nil, nil, err
		}
		for rows.Next() {
			var id int64
			if err := rows.Scan(&id); err != nil {
				rows.Close()
				return nil, nil, err
			}
			ids = append(ids, id)
		}
		if err := rows.Close(); err != nil {
			return nil, nil, err
		}
		if err := rows.Err(); err != nil {
			return nil, nil, err
		}
	}
	for _, id := range ids {
		lease, err := s.Acquire(id)
		if errors.Is(err, ErrExecuting) {
			owned = append(owned, id)
			continue
		}
		var task *ormu.Task
		if err == nil {
			// Read under the lease: the previous owner may have run or cancelled the row meanwhile.
			if task, err = qu.GetTask(ctx, id); err == nil && task.Status == ormu.BtStatusInit {
				found = append(found, orphan{task, lease})
				continue
			}
			lease.Close()
		}
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			for _, o := range found {
				o.lease.Close()
			}
			return nil, nil, fmt.Errorf("check queued task %d: %w", id, err)
		}
	}
	return found, owned, nil
}
