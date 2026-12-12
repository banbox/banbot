package dev

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"time"

	tasks "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
)

const mcpTaskMaxWaitMS = 5000

type mcpTaskStatusArgs struct {
	TaskID int64 `json:"task_id" validate:"required,gt=0" jsonschema:"Persistent research task ID"`
	WaitMS int64 `json:"wait_ms,omitempty" validate:"min=0,max=5000" jsonschema:"Wait up to this many milliseconds (0 to 5000) when a progress token is supplied"`
}

type mcpTaskRetrySuggestion struct {
	Action  string `json:"action"`
	Tool    string `json:"tool"`
	AfterMS int64  `json:"after_ms,omitempty"`
	Reason  string `json:"reason"`
}

func (s *DevServer) prepareMCPTaskStatus(ctx context.Context) error {
	_, conn, err := s.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	return tasks.EnsureStatusLog(ctx, conn.DB)
}

// Call after the submission transaction has been released. Its committed
// task may already have advanced since the caller received the original row.
func (s *DevServer) mcpLoadTaskView(ctx context.Context, task *ormu.Task) (any, error) {
	return s.mcpGetTask(ctx, mcpTaskStatusArgs{TaskID: task.ID}, &mcp.Source{})
}

func (s *DevServer) mcpGetTask(ctx context.Context, args mcpTaskStatusArgs, source *mcp.Source) (any, error) {
	source.TaskID = &args.TaskID
	_, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, mcpResearchTaskError(openErr, "lookup", "task_id")
	}
	defer conn.Close()
	if err := tasks.EnsureStatusLog(ctx, conn.DB); err != nil {
		return nil, mcpResearchTaskError(err, "lookup", "task_id")
	}
	task, updated, err := tasks.LoadStatus(ctx, conn.DB, args.TaskID)
	if err != nil {
		return nil, mcpResearchTaskError(err, "lookup", "task_id")
	}
	if args.WaitMS > 0 && mcp.HasProgress(ctx) {
		task, updated, err = tasks.WaitStatus(ctx, conn.DB, task, updated, time.Duration(args.WaitMS)*time.Millisecond,
			func(ctx context.Context, value float64, stage string) error {
				return mcp.NotifyProgress(ctx, value, 1, stage)
			})
		if err != nil {
			return nil, mcpResearchTaskError(err, "lookup", "task_id")
		}
	}
	setMCPTaskSource(source, task)
	return s.mcpTaskStatusView(task, updated), nil
}

func mcpTaskLifecycle(status int64) (stage string, terminal bool) { return tasks.Lifecycle(status) }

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
