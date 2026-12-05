package dev

import (
	"context"
	"database/sql"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
)

const (
	mcpTaskMaxWaitMS = 5000
	mcpTaskPollDelay = 250 * time.Millisecond
)

type mcpTaskStatusArgs struct {
	TaskID int64 `json:"task_id" jsonschema:"Persistent research task ID"`
	WaitMS int64 `json:"wait_ms,omitempty" jsonschema:"Wait up to this many milliseconds (0 to 5000) when a progress token is supplied"`
}

type mcpTaskRetrySuggestion struct {
	Action  string `json:"action"`
	Tool    string `json:"tool"`
	AfterMS int64  `json:"after_ms,omitempty"`
	Reason  string `json:"reason"`
}

// SQLite records lifecycle writes in the same transaction as the task update,
// including writes by workers and other server instances sharing the data dir.
func ensureMCPTaskStatus(ctx context.Context, db *sql.DB) error {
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

func (s *DevServer) prepareMCPTaskStatus(ctx context.Context) error {
	_, conn, err := s.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	return ensureMCPTaskStatus(ctx, conn.DB)
}

func loadMCPTaskStatus(ctx context.Context, db *sql.DB, id int64) (*ormu.Task, sql.NullInt64, error) {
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
	case "backtest", optimizeMode, mcpDownloadMode:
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

// Call after the submission transaction has been released. Its committed
// task may already have advanced since the caller received the original row.
func (s *DevServer) mcpLoadTaskView(ctx context.Context, task *ormu.Task) (any, error) {
	return s.mcpGetTask(ctx, mcpTaskStatusArgs{TaskID: task.ID}, &mcp.Source{})
}

func (s *DevServer) mcpGetTask(ctx context.Context, args mcpTaskStatusArgs, source *mcp.Source) (any, error) {
	if args.TaskID <= 0 {
		return nil, &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "task_id", Reason: "expected a positive task ID"}
	}
	if args.WaitMS < 0 || args.WaitMS > mcpTaskMaxWaitMS {
		return nil, &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: "wait_ms", Reason: "expected 0 to 5000 milliseconds"}
	}
	source.TaskID = &args.TaskID
	_, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, mcpResearchTaskError(openErr, "lookup", "task_id")
	}
	defer conn.Close()
	if err := ensureMCPTaskStatus(ctx, conn.DB); err != nil {
		return nil, mcpResearchTaskError(err, "lookup", "task_id")
	}
	task, updated, err := loadMCPTaskStatus(ctx, conn.DB, args.TaskID)
	if err != nil {
		return nil, mcpResearchTaskError(err, "lookup", "task_id")
	}
	if args.WaitMS > 0 && mcp.HasProgress(ctx) {
		task, updated, err = waitMCPTaskStatus(ctx, conn.DB, task, updated, time.Duration(args.WaitMS)*time.Millisecond)
		if err != nil {
			return nil, mcpResearchTaskError(err, "lookup", "task_id")
		}
	}
	setMCPTaskSource(source, task)
	return s.mcpTaskStatusView(task, updated), nil
}

func waitMCPTaskStatus(ctx context.Context, db *sql.DB, task *ormu.Task, updated sql.NullInt64, wait time.Duration) (*ormu.Task, sql.NullInt64, error) {
	waitCtx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	ticker := time.NewTicker(mcpTaskPollDelay)
	defer ticker.Stop()
	lastProgress := -1.0
	for {
		stage, terminal := mcpTaskLifecycle(task.Status)
		if terminal {
			return task, updated, nil
		}
		progress := min(1, max(0, task.Progress))
		if !math.IsNaN(progress) && progress > lastProgress {
			if err := mcp.NotifyProgress(waitCtx, progress, 1, stage); err != nil {
				return task, updated, ctx.Err()
			}
			lastProgress = progress
		}
		select {
		case <-waitCtx.Done():
			return task, updated, ctx.Err()
		case <-ticker.C:
			next, nextUpdated, err := loadMCPTaskStatus(waitCtx, db, task.ID)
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

func mcpTaskLifecycle(status int64) (stage string, terminal bool) {
	switch status {
	case ormu.BtStatusInit:
		return "queued", false
	case ormu.BtStatusRunning:
		return "running", false
	case ormu.BtStatusDone:
		return "succeeded", true
	case ormu.BtStatusFail:
		return "failed", true
	case btStatusCancelled:
		return "cancelled", true
	case btStatusInterrupted:
		return "interrupted", true
	default:
		return "unknown", false
	}
}

func (s *DevServer) mcpTaskStatusView(task *ormu.Task, updated sql.NullInt64) map[string]any {
	view := mcpTaskView(task)
	stage, terminal := mcpTaskLifecycle(task.Status)
	view["status"], view["progress"] = task.Status, task.Progress
	view["stage"] = stage
	view["terminal"] = terminal
	view["updated_at_ms"] = nil
	if updated.Valid {
		view["updated_at_ms"] = updated.Int64
	} else if task.CreateAt > 0 && stage == "queued" {
		view["updated_at_ms"] = task.CreateAt
	}
	view["artifacts"] = s.mcpTaskArtifacts(task)
	view["retry_suggestion"] = mcpTaskRetry(task.Mode, stage)
	return view
}

func mcpTaskRetry(mode, stage string) *mcpTaskRetrySuggestion {
	switch stage {
	case "queued", "running":
		return &mcpTaskRetrySuggestion{Action: "poll", Tool: "get_task", AfterMS: 1000,
			Reason: "Use the same task ID to check for updates."}
	case "failed", "cancelled", "interrupted":
		tool := "submit_backtest"
		switch mode {
		case optimizeMode:
			tool = "submit_optimize"
		case mcpDownloadMode:
			tool = "submit_data_download"
		}
		reason := "Review the failure before submitting a replacement with a new idempotency key."
		if stage == "cancelled" {
			reason = "Submit with a new idempotency key to start a replacement."
		} else if stage == "interrupted" {
			reason = "The executor exited. Submit with a new idempotency key to start a replacement."
			if mode == "backtest" {
				return &mcpTaskRetrySuggestion{Action: "rerun", Tool: "rerun_backtest", Reason: "Rerun from the saved configuration with a new idempotency key."}
			}
		}
		return &mcpTaskRetrySuggestion{Action: "resubmit", Tool: tool, Reason: reason}
	default:
		return nil
	}
}

func (s *DevServer) mcpTaskArtifacts(task *ormu.Task) []string {
	artifacts := make([]string, 0, 2)
	if task.Mode == optimizeMode {
		dir, err := s.optimizeDir(task)
		if err == nil && optimizeRealDir(filepath.Join(dir, optimizeResultsDir)) == nil {
			uri := mcpOptimizeResourceBase + strconv.FormatInt(task.ID, 10) + "/trials"
			return append(artifacts, uri)
		}
		return artifacts
	}
	if task.Mode != "backtest" {
		return artifacts
	}
	uri := mcpBacktestResourceBase + strconv.FormatInt(task.ID, 10)
	if task.Config != "" && len(task.Config) <= artifactConfigLimit {
		artifacts = append(artifacts, uri+"/config")
	}
	root, base, err := s.openArtifactTask(task)
	if err != nil {
		return artifacts
	}
	defer root.Close()
	if task.Config == "" && hasMCPTaskArtifact(root, ".", "config.yml", artifactConfigLimit) {
		artifacts = append(artifacts, uri+"/config")
	}
	dirs, dirErr := s.artifactResultDirs(task, base)
	if dirErr == nil && task.Config == "" && len(artifacts) == 0 {
		for _, dir := range dirs {
			if hasMCPTaskArtifact(root, dir, "config.yml", artifactConfigLimit) {
				artifacts = append(artifacts, uri+"/config")
				break
			}
		}
	}
	if artifactReady(task, true) == nil {
		if hasMCPTaskArtifact(root, ".", "run.json", artifactJSONLimit) ||
			hasMCPTaskArtifact(root, "run", "run.json", artifactJSONLimit) ||
			dirErr == nil && len(dirs) > 0 && hasMCPTaskArtifact(root, dirs[0], "detail.json", artifactJSONLimit) {
			return append(artifacts, uri+"/summary")
		}
	}
	return artifacts
}

func hasMCPTaskArtifact(root *os.Root, dir, name string, maxBytes int64) bool {
	if dir != "." {
		sub, err := openArtifactDir(root, dir)
		if err != nil {
			return false
		}
		defer sub.Close()
		root = sub
	}
	info, err := root.Lstat(name)
	return err == nil && info.Mode().IsRegular() && info.Size() <= maxBytes
}
