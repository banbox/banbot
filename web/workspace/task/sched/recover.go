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

// Recover runs before HTTP or stdio accepts requests: it migrates legacy stored arguments and marks
// running rows whose executor is gone as interrupted. A live subprocess can retain its lease after
// its supervisor exits, so rows still owned at startup are rechecked in the background until their
// owners finish.
func (s *Scheduler) Recover() error {
	if err := s.migrate(); err != nil {
		return err
	}
	active, err := s.recoverRows(s.deps.Ctx, nil)
	if err != nil || len(active) == 0 {
		return err
	}
	s.deps.Wg.Go(func() {
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for len(active) > 0 {
			select {
			case <-s.deps.Ctx.Done():
				return
			case <-ticker.C:
			}
			next, err := s.recoverRows(s.deps.Ctx, active)
			if err != nil {
				if s.deps.Ctx.Err() == nil {
					s.logger().Warn("recheck task execution", zap.Error(err))
				}
				continue
			}
			active = next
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
