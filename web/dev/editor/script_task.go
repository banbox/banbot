package editor

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"
	"slices"
	"strconv"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banbot/web/workspace/scriptrun"
)

const ScriptRunMode = scriptrun.Mode

type (
	ScriptRunInfo    = scriptrun.Info
	ScriptRunView    = scriptrun.View
	ScriptRunPage    = scriptrun.Page
	ScriptRunRequest = scriptrun.Request
)

func ScriptRunViewOf(task *ormu.Task) ScriptRunView { return scriptrun.ViewOf(task) }

func (s *Handlers) providers(maxRows int) script.Providers {
	return scriptrun.DefaultProviders(s.Data, maxRows)
}

// newScriptRunner wires the script-run executor to this server's database, lifecycle and read providers.
func (s *Handlers) newScriptRunner() *scriptrun.Runner {
	return scriptrun.NewRunner(scriptrun.Deps{
		Parent: func() context.Context { return s.Ctx }, DataDir: s.DataDir, Conn: s.Conn, Log: s.Logger,
		Admit: scriptrun.Admission(&s.Tools.Mu, &s.Stopped, &s.Wg), Insert: s.InsertMaintenanceTask,
		Providers: s.providers,
	})
}

func fault[T any](v T, err error) (T, error) { return v, devapi.FaultError(err) }

// SubmitScriptRun queues a research/ui script run as a task-center task.
func (s *Handlers) SubmitScriptRun(ctx context.Context, req ScriptRunRequest) (*ScriptRunView, error) {
	view, err := fault(s.scriptRuns.Submit(ctx, req))
	return view, devapi.McpSubmissionError(err)
}

func (s *Handlers) ScriptRunStatus(ctx context.Context, id int64) (*ScriptRunView, error) {
	return fault(s.scriptRuns.Status(ctx, id))
}

func (s *Handlers) CanCancelScriptRun(id int64) bool { return s.scriptRuns.CanCancel(id) }

// CancelScriptRun cancels a run executing in this process.
func (s *Handlers) CancelScriptRun(ctx context.Context, id int64) (*ScriptRunView, error) {
	return fault(s.scriptRuns.Cancel(ctx, id))
}

func (s *Handlers) ScriptRunResult(ctx context.Context, id int64, offset, limit int) (*ScriptRunPage, error) {
	return fault(s.scriptRuns.Result(ctx, id, offset, limit))
}

// scriptEnv is this server's script environment, built on first use; nil without a data dir.
func (s *Handlers) scriptEnv() *scriptmcp.Env {
	s.lazy.mu.Lock()
	defer s.lazy.mu.Unlock()
	if s.lazy.script == nil {
		s.lazy.script = scriptrun.NewEnv(s.DataDir(), s.Scripts, s.submitScriptTask, s.providers)
	}
	return s.lazy.script
}

func (s *Handlers) RegisterMCPScript(r *mcp.Registry) { scriptmcp.Register(r, s.scriptEnv) }

func (s *Handlers) RegisterMCPStrategy(r *mcp.Registry) { op.MCP(r, s.strategyToolOps()...) }

// ScriptOps are the script page routes; they share the MCP implementation in web/scriptmcp.
func (s *Handlers) ScriptOps() []op.Op {
	return slices.Concat(scriptmcp.ReadOps(s, (*Handlers).scriptEnv, false), scriptmcp.WriteOps(s, (*Handlers).scriptEnv))
}

// submitScriptTask turns a scriptmcp.RunRequest into a script_run task.
func (s *Handlers) submitScriptTask(ctx context.Context, req scriptmcp.RunRequest) (string, error) {
	run, err := scriptrun.FromScript(ctx, s.scriptEnv(), req)
	if err != nil {
		return "", err
	}
	view, err := s.SubmitScriptRun(ctx, run)
	if err != nil {
		return "", err
	}
	return strconv.FormatInt(view.TaskID, 10), nil
}
