package common

import (
	"context"
	"database/sql"
	"errors"
	"regexp"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/report"
)

type McpPathArgs struct {
	Path string `json:"path" validate:"required" jsonschema:"Strategy project relative Go source path"`
}

type McpStrategyArgs struct {
	Name   string `json:"name" validate:"required" jsonschema:"Registered strategy name or factor catalog ID"`
	Engine string `json:"engine,omitempty" jsonschema:"Optional engine: time_series or factor"`
}

type McpSaveArgs struct {
	McpPathArgs
	Content string `json:"content"`
	Digest  string `json:"digest"`
}

var McpBuildTarget = regexp.MustCompile(`^[a-z0-9]+$`)

func McpError(stage, field, reason string) error {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
}

// mcpProjectPath confines a tool's path to the strategy project; see editor.Project.SourcePath.
func (s *Core) McpProjectPath(path string, source bool) (string, error) {
	rel, err := s.Project().SourcePath(path, source)
	var refused *editor.PathError
	if errors.As(err, &refused) {
		return "", McpError("validation", "path", refused.Reason)
	}
	return rel, err
}

type McpTaskArgs struct {
	TaskID int64 `json:"task_id" validate:"required,gt=0" jsonschema:"Persistent task ID"`
}

// mcpToolMaxBytes bounds one research tool result.
const McpToolMaxBytes = 8 << 20

// mcpMeta describes a research MCP tool. Read tools are idempotent; so are the keyed write tools.
func McpMeta(name, summary string, level op.Level) op.Meta {
	return op.Meta{Name: name, Summary: summary, Level: level, Idempotent: true, MaxBytes: McpToolMaxBytes}
}

func (s *Core) McpTask(ctx context.Context, id int64, source *mcp.Source, backtestOnly bool) (*ormu.Task, error) {
	if id <= 0 {
		return nil, McpError("validation", "task_id", "expected a positive task ID")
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
		return nil, McpError("lookup", "task_id", "research task was not found")
	}
	if lookupErr != nil {
		return nil, lookupErr
	}
	SetMCPTaskSource(source, task)
	return task, nil
}

func SetMCPTaskSource(source *mcp.Source, task *ormu.Task) {
	source.TaskID = &task.ID
	if task.StartAt > 0 {
		source.StartMS = &task.StartAt
	}
	if task.StopAt > 0 {
		source.EndMS = &task.StopAt
	}
}

func McpTaskView(task *ormu.Task) map[string]any {
	result := task.ToMap()
	report.AppendMetadata(task, result)
	OmitMCPTaskInternals(result)
	return result
}

func OmitMCPTaskInternals(task map[string]any) {
	for _, name := range []string{"args", "config", "info", "reportPaths"} {
		delete(task, name)
	}
}
