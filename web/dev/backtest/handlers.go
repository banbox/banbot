// Package backtest serves the developer Web backtest domain: task submission and scheduling, the backtest
// operations (served by workspace/btops over the report and artifact services), determinism checks and the
// MCP backtest tools.
package backtest

import (
	"context"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/artifact"
	"github.com/banbox/banbot/web/workspace/btops"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
)

// Handlers serves the backtest domain over the shared core.
type Handlers struct {
	*common.Core
	// Report serves the report, artifact and MCP backtest operations.
	Report            btops.Host
	backtestPreflight func(*config.Spec) error
	inspectBacktest   func(*config.Spec) (*common.BacktestInspection, error)
}

// BtTaskID names one backtest task.
type BtTaskID struct {
	TaskID int64 `json:"task_id" query:"task_id" validate:"gt=0"`
}

// New binds the backtest domain and attaches its task scheduler and task-view hook to the core.
func New(c *common.Core, preflight func(*config.Spec) error, inspect func(*config.Spec) (*common.BacktestInspection, error)) *Handlers {
	h := &Handlers{Core: c, backtestPreflight: preflight, inspectBacktest: inspect}
	c.Sched = h.NewScheduler()
	c.Notify = c.Sched.Queue()
	c.LoadTaskView = h.mcpLoadTaskView
	h.Report = btops.Host{
		Service: h.Reports, Conn: h.dbConn, Logger: h.Logger, DataDir: h.DataDir, ParsePath: h.ProjectPath, RootDir: h.GetRootDir,
		LogFile: func() string {
			if h.Data == nil || h.Data.Core == nil {
				return ""
			}
			return h.Data.Core.LogFile()
		},
		Secrets: func() []string {
			if h.Data == nil || h.Data.Config == nil {
				return nil
			}
			return h.Data.Config.View().SecretStrings()
		},
		Store: h.artifactStore(),
		RedactDraft: func(raw []byte) ([]byte, error) {
			draft, _, err := h.DraftSecrets.Redact(raw)
			return draft, err
		},
		Task: func(ctx context.Context, id int64, source *mcp.Source) (*ormu.Task, error) {
			return h.McpTask(ctx, id, source, true)
		},
		View: func(ctx context.Context, task *ormu.Task) (map[string]any, error) {
			view, err := h.mcpLoadTaskView(ctx, task)
			out, _ := view.(map[string]any)
			return out, err
		},
		Writes:   &h.McpWrites.Idempotency,
		Confirms: &h.McpWrites.Confirms,
	}
	return h
}

// dbConn opens the task database as a plain error.
func (s *Handlers) dbConn() (*ormu.Queries, *sqlitex.TrackedDB, error) {
	qu, conn, err := s.Conn()
	if err != nil {
		return nil, nil, err
	}
	return qu, conn, nil
}

// artifactStore binds the artifact package to this server.
func (s *Handlers) artifactStore() *artifact.Store {
	return &artifact.Store{Deps: artifact.Deps{
		Conn:        s.dbConn,
		BacktestDir: s.BacktestDir,
		TaskDir:     s.TaskBaseDir,
		ReportDirs:  s.TaskReportDirs,
		Prepare: func(c map[string]string, p []string) (string, []string, error) {
			return runcfg.Prepare(s.ProjectPath, c, p)
		},
		Overlay: func(c map[string]string, p []string, databaseOnly bool) (map[string]string, []string, error) {
			configs, paths, _, err := s.Workspace().Under(s.ProjectPath, c, p, databaseOnly)
			return configs, paths, err
		},
		Hold: func(id int64, full, stored []byte) { s.Sched.HoldSecrets(id, full, stored) },
		Load: func(files []string) (artifact.Loaded, error) {
			spec, cfg, raw, err := s.loadBacktestRunSpec(files)
			if err != nil {
				return artifact.Loaded{}, err
			}
			return artifact.Loaded{Raw: raw, Cfg: cfg, Args: func(path string, separate bool) string {
				return report.BacktestArgs(spec, path, separate)
			}}, nil
		},
		NewTicket: func(mode, key string, input any) (artifact.Ticket, error) {
			submission, err := devapi.NewMCPSubmission(mode, key, input)
			if err != nil {
				return nil, err
			}
			return submission, nil
		},
		Notify: func(task *ormu.Task) {
			select {
			case s.Notify <- task:
			case <-s.Ctx.Done():
			}
		},
	}}
}
