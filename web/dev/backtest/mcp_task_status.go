package backtest

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	tasks "github.com/banbox/banbot/web/workspace/task"
)

const mcpTaskMaxWaitMS = 5000

type McpTaskStatusArgs struct {
	TaskID int64 `json:"task_id" validate:"required,gt=0" jsonschema:"Persistent research task ID"`
	WaitMS int64 `json:"wait_ms,omitempty" validate:"min=0,max=5000" jsonschema:"Wait up to this many milliseconds (0 to 5000) when a progress token is supplied"`
}

func (s *Handlers) PrepareMCPTaskStatus(ctx context.Context) error {
	_, conn, err := s.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	return tasks.EnsureStatusLog(ctx, conn.DB)
}

// Call after the submission transaction has been released. Its committed
// task may already have advanced since the caller received the original row.
func (s *Handlers) mcpLoadTaskView(ctx context.Context, task *ormu.Task) (any, error) {
	return s.McpGetTask(ctx, McpTaskStatusArgs{TaskID: task.ID}, &mcp.Source{})
}

func (s *Handlers) McpGetTask(ctx context.Context, args McpTaskStatusArgs, source *mcp.Source) (any, error) {
	source.TaskID = &args.TaskID
	_, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, common.McpResearchTaskError(openErr, "lookup", "task_id")
	}
	defer conn.Close()
	if err := tasks.EnsureStatusLog(ctx, conn.DB); err != nil {
		return nil, common.McpResearchTaskError(err, "lookup", "task_id")
	}
	task, updated, err := tasks.LoadStatus(ctx, conn.DB, args.TaskID)
	if err != nil {
		return nil, common.McpResearchTaskError(err, "lookup", "task_id")
	}
	if args.WaitMS > 0 && mcp.HasProgress(ctx) {
		task, updated, err = tasks.WaitStatus(ctx, conn.DB, task, updated, time.Duration(args.WaitMS)*time.Millisecond,
			func(ctx context.Context, value float64, stage string) error {
				return mcp.NotifyProgress(ctx, value, 1, stage)
			})
		if err != nil {
			return nil, common.McpResearchTaskError(err, "lookup", "task_id")
		}
	}
	common.SetMCPTaskSource(source, task)
	return s.mcpTaskStatusView(task, updated), nil
}

func mcpTaskLifecycle(status int64) (stage string, terminal bool) { return tasks.Lifecycle(status) }

func (s *Handlers) mcpTaskStatusView(task *ormu.Task, updated sql.NullInt64) map[string]any {
	view := common.McpTaskView(task)
	tasks.StampStatus(view, task, updated)
	view["artifacts"] = s.mcpTaskArtifacts(task)
	return view
}

func (s *Handlers) mcpTaskArtifacts(task *ormu.Task) []string {
	artifacts := make([]string, 0, 2)
	if task.Mode == common.OptimizeMode {
		dir, err := s.OptimizeDir(task)
		if err == nil && common.OptimizeRealDir(filepath.Join(dir, common.OptimizeResultsDir)) == nil {
			uri := common.McpOptimizeResourceBase + strconv.FormatInt(task.ID, 10) + "/trials"
			return append(artifacts, uri)
		}
		return artifacts
	}
	if task.Mode != "backtest" {
		return artifacts
	}
	uri := common.McpBacktestResourceBase + strconv.FormatInt(task.ID, 10)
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
