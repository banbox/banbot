package common

import (
	"context"
	"database/sql"
	"errors"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/editor"
)

// mcpProjectPath confines a tool's path to the strategy project; see editor.Project.SourcePath.
func (s *Core) McpProjectPath(path string, source bool) (string, error) {
	rel, err := s.Project().SourcePath(path, source)
	var refused *editor.PathError
	if errors.As(err, &refused) {
		return "", devapi.McpError("validation", "path", refused.Reason)
	}
	return rel, err
}

func (s *Core) McpTask(ctx context.Context, id int64, source *mcp.Source, backtestOnly bool) (*ormu.Task, error) {
	if id <= 0 {
		return nil, devapi.McpError("validation", "task_id", "expected a positive task ID")
	}
	source.TaskID = &id
	qu, conn, err := s.Conn()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	task, lookupErr := qu.GetTask(ctx, id)
	if errors.Is(lookupErr, sql.ErrNoRows) || lookupErr == nil &&
		(task.Mode != "backtest" && (backtestOnly || (task.Mode != McpDownloadMode && task.Mode != OptimizeMode))) {
		return nil, devapi.McpError("lookup", "task_id", "research task was not found")
	}
	if lookupErr != nil {
		return nil, lookupErr
	}
	devapi.SetMCPTaskSource(source, task)
	return task, nil
}
