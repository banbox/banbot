package backtest

import (
	"context"
	"database/sql"
	"github.com/banbox/banbot/web/workspace/devapi"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/artifact"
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
	var progress func(context.Context, float64, string) error
	if mcp.HasProgress(ctx) {
		progress = func(ctx context.Context, value float64, stage string) error {
			return mcp.NotifyProgress(ctx, value, 1, stage)
		}
	}
	type loaded struct {
		task    *ormu.Task
		updated sql.NullInt64
	}
	got, err := withDB(s, func(_ *ormu.Queries, conn *sqlitex.TrackedDB) (loaded, error) {
		task, updated, err := tasks.ReadStatus(ctx, conn.DB, args.TaskID, time.Duration(args.WaitMS)*time.Millisecond, progress)
		return loaded{task, updated}, err
	})
	if err != nil {
		return nil, devapi.McpResearchTaskError(err, "lookup", "task_id")
	}
	devapi.SetMCPTaskSource(source, got.task)
	return s.mcpTaskStatusView(got.task, got.updated), nil
}

func mcpTaskLifecycle(status int64) (stage string, terminal bool) { return tasks.Lifecycle(status) }

func (s *Handlers) mcpTaskStatusView(task *ormu.Task, updated sql.NullInt64) map[string]any {
	view := devapi.McpTaskView(task)
	tasks.StampStatus(view, task, updated)
	view["artifacts"] = s.artifactStore().Resources(task,
		artifact.ResourceBases{Backtest: devapi.McpBacktestResourceBase, Optimize: devapi.McpOptimizeResourceBase},
		func(task *ormu.Task) bool {
			dir, err := s.OptimizeDir(task)
			return err == nil && common.OptimizeRealDir(filepath.Join(dir, common.OptimizeResultsDir)) == nil
		})
	return view
}
