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
	if err := ensureRunStart(ctx, db); err != nil {
		return err
	}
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

// ensureRunStart records when each task began running, including runs by workers and other server instances.
func ensureRunStart(ctx context.Context, db *sql.DB) error {
	var installed bool
	err := db.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM sqlite_schema WHERE type = 'trigger' AND name = 'dev_task_run_start')`).Scan(&installed)
	if err != nil || installed {
		return err
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	_, err = tx.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS dev_task_run (
		task_id INTEGER PRIMARY KEY, started_at_ms INTEGER NOT NULL);
	CREATE TRIGGER IF NOT EXISTS dev_task_run_start AFTER UPDATE OF status ON task
	WHEN NEW.status = 2 AND OLD.status != 2
	BEGIN
		INSERT OR REPLACE INTO dev_task_run (task_id, started_at_ms)
		VALUES (NEW.id, CAST(round(unixepoch('subsec') * 1000) AS INTEGER));
	END;
	CREATE TRIGGER IF NOT EXISTS dev_task_run_delete AFTER DELETE ON task
	BEGIN
		DELETE FROM dev_task_run WHERE task_id = OLD.id;
	END;`)
	if err != nil {
		return err
	}
	return tx.Commit()
}

// RunStart is when the task last began running, 0 when that was not recorded.
func RunStart(ctx context.Context, db *sql.DB, id int64) (int64, error) {
	var ms sql.NullInt64
	err := db.QueryRowContext(ctx, `SELECT (SELECT started_at_ms FROM dev_task_run WHERE task_id = ?)`, id).Scan(&ms)
	return ms.Int64, err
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

// RetrySuggestion tells an agent what to do next with a task in a given lifecycle stage.
type RetrySuggestion struct {
	Action  string `json:"action"`
	Tool    string `json:"tool"`
	AfterMS int64  `json:"after_ms,omitempty"`
	Reason  string `json:"reason"`
}

// Retry suggests polling an active task and resubmitting (or rerunning a backtest of) a failed,
// cancelled or interrupted one; nil for finished tasks.
func Retry(mode, stage string) *RetrySuggestion {
	switch stage {
	case "queued", "running":
		return &RetrySuggestion{Action: "poll", Tool: "get_task", AfterMS: 1000,
			Reason: "Use the same task ID to check for updates."}
	case "failed", "cancelled", "interrupted":
		tool := "submit_backtest"
		switch mode {
		case ModeOptimize:
			tool = "submit_optimize"
		case ModeDownload:
			tool = "submit_data_download"
		}
		reason := "Review the failure before submitting a replacement with a new idempotency key."
		if mode == ModeBacktest {
			reason = "Read the reason with search_backtest_logs (query Error), fix it, then submit with a new idempotency key."
		}
		switch stage {
		case "cancelled":
			reason = "Submit with a new idempotency key to start a replacement."
		case "interrupted":
			if mode == ModeBacktest {
				return &RetrySuggestion{Action: "rerun", Tool: "rerun_backtest", Reason: "Rerun from the saved configuration with a new idempotency key."}
			}
			reason = "The executor exited. Submit with a new idempotency key to start a replacement."
		}
		return &RetrySuggestion{Action: "resubmit", Tool: tool, Reason: reason}
	}
	return nil
}

// StampStatus adds the lifecycle fields of task to a task view: status, progress, stage, terminal
// and the last update time (the creation time while queued without a log entry).
func StampStatus(view map[string]any, task *ormu.Task, updated sql.NullInt64) {
	stage, terminal := Lifecycle(task.Status)
	view["status"], view["progress"], view["stage"], view["terminal"] = task.Status, task.Progress, stage, terminal
	view["updated_at_ms"] = nil
	if updated.Valid {
		view["updated_at_ms"] = updated.Int64
	} else if task.CreateAt > 0 && stage == "queued" {
		view["updated_at_ms"] = task.CreateAt
	}
	view["retry_suggestion"] = Retry(task.Mode, stage)
}

// ReadStatus prepares the status log and loads the task; with wait and progress it then waits for the
// task to reach a terminal stage as WaitStatus does.
func ReadStatus(ctx context.Context, db *sql.DB, id int64, wait time.Duration,
	progress func(ctx context.Context, value float64, stage string) error) (*ormu.Task, sql.NullInt64, error) {
	if err := EnsureStatusLog(ctx, db); err != nil {
		return nil, sql.NullInt64{}, err
	}
	task, updated, err := LoadStatus(ctx, db, id)
	if err != nil || wait <= 0 || progress == nil {
		return task, updated, err
	}
	return WaitStatus(ctx, db, task, updated, wait, progress)
}
