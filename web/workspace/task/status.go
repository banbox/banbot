package task

import (
	"context"
	"database/sql"
	"math"
	"time"

	"github.com/banbox/banbot/orm/ormu"
)

// StatusPollDelay is how often WaitStatus rereads a task.
const StatusPollDelay = 250 * time.Millisecond

// EnsureStatusLog installs, once per database, the triggers that record lifecycle writes of
// backtest, optimization and download tasks in the same transaction as the task update, including
// writes by workers and other server instances sharing the data directory.
func EnsureStatusLog(ctx context.Context, db *sql.DB) error {
	var installed bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = 'dev_mcp_task_status_update')`).Scan(&installed)
	if err != nil || installed {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS dev_mcp_task_status (
		task_id INTEGER PRIMARY KEY, updated_at_ms INTEGER NOT NULL);
	CREATE TRIGGER IF NOT EXISTS dev_mcp_task_status_insert AFTER INSERT ON task
	WHEN NEW.status IN (1, 2) AND NEW.create_at > 0
		AND NEW.mode IN ('backtest', 'optimize', 'data_download')
	BEGIN
		INSERT INTO dev_mcp_task_status (task_id, updated_at_ms) VALUES (NEW.id, NEW.create_at);
	END;
	CREATE TRIGGER IF NOT EXISTS dev_mcp_task_status_delete AFTER DELETE ON task
	BEGIN
		DELETE FROM dev_mcp_task_status WHERE task_id = OLD.id;
	END;
	CREATE TRIGGER IF NOT EXISTS dev_mcp_task_status_update AFTER UPDATE OF status, progress ON task
	WHEN (OLD.status != NEW.status OR OLD.progress != NEW.progress)
		AND NEW.mode IN ('backtest', 'optimize', 'data_download')
	BEGIN
		INSERT INTO dev_mcp_task_status (task_id, updated_at_ms)
		VALUES (NEW.id, CAST(round(unixepoch('subsec') * 1000) AS INTEGER))
		ON CONFLICT(task_id) DO UPDATE SET updated_at_ms = max(updated_at_ms, excluded.updated_at_ms);
	END;`)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// LoadStatus reads a backtest, optimization or download task together with its last lifecycle
// update time in one read transaction. Other modes yield sql.ErrNoRows.
func LoadStatus(ctx context.Context, db *sql.DB, id int64) (*ormu.Task, sql.NullInt64, error) {
	var updated sql.NullInt64
	tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return nil, updated, err
	}
	defer tx.Rollback()
	task, err := ormu.New(tx).GetTask(ctx, id)
	if err != nil {
		return nil, updated, err
	}
	switch task.Mode {
	case ModeBacktest, ModeOptimize, ModeDownload:
	default:
		return nil, updated, sql.ErrNoRows
	}
	err = tx.QueryRowContext(ctx, `SELECT
		(SELECT updated_at_ms FROM dev_mcp_task_status WHERE task_id = ?)`, id).Scan(&updated)
	if err != nil {
		return nil, updated, err
	}
	return task, updated, tx.Commit()
}

// WaitStatus rereads the task until it is terminal or wait elapses (then ctx's deadline error is
// returned). progress is called with each new stage progress in [0, 1]; its error aborts the wait.
func WaitStatus(ctx context.Context, db *sql.DB, task *ormu.Task, updated sql.NullInt64, wait time.Duration,
	progress func(ctx context.Context, value float64, stage string) error) (*ormu.Task, sql.NullInt64, error) {
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	ticker := time.NewTicker(StatusPollDelay)
	defer ticker.Stop()
	last := -1.0
	for {
		stage, terminal := Lifecycle(task.Status)
		if terminal {
			return task, updated, nil
		}
		value := min(1, max(0, task.Progress))
		if !math.IsNaN(value) && value > last {
			if err := progress(waitCtx, value, stage); err != nil {
				return task, updated, ctx.Err()
			}
			last = value
		}
		select {
		case <-waitCtx.Done():
			return task, updated, ctx.Err()
		case <-ticker.C:
			next, nextUpdated, err := LoadStatus(waitCtx, db, task.ID)
			if waitCtx.Err() != nil {
				return task, updated, ctx.Err()
			}
			if err != nil {
				return nil, updated, err
			}
			task, updated = next, nextUpdated
		}
	}
}
