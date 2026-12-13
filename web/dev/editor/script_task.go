package editor

import (
	"context"
	"database/sql"
	"fmt"
	"strconv"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/hosts"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/scriptrun"
	"github.com/gofiber/fiber/v2"
)

const ScriptRunMode = scriptrun.Mode

type (
	ScriptRunInfo    = scriptrun.Info
	ScriptRunView    = scriptrun.View
	ScriptRunPage    = scriptrun.Page
	ScriptRunRequest = scriptrun.Request
)

func ScriptRunViewOf(task *ormu.Task) ScriptRunView { return scriptrun.ViewOf(task) }

// newScriptRunner wires the script-run executor to this server's database, lifecycle and read providers.
func (s *Handlers) newScriptRunner() *scriptrun.Runner {
	return scriptrun.NewRunner(scriptrun.Deps{
		Parent: func() context.Context { return s.Ctx }, DataDir: s.DataDir, Conn: s.Conn, Log: s.Logger,
		Admit: func() (func(), error) {
			s.Tools.Mu.Lock()
			defer s.Tools.Mu.Unlock()
			if s.Stopped.Load() {
				return nil, fiber.NewError(fiber.StatusServiceUnavailable, "dev server is stopping")
			}
			s.Wg.Add(1)
			return s.Wg.Done, nil
		},
		Insert: func(ctx context.Context, tx *sql.Tx, p ormu.AddTaskParams, commit func(int64) error) (*ormu.Task, scriptrun.Lease, error) {
			task, lease, err := s.InsertMaintenanceTask(ctx, tx, p, commit)
			if err != nil {
				return nil, nil, err
			}
			return task, lease, nil
		},
		Providers: s.defaultScriptProviders,
	})
}

func (s *Handlers) defaultScriptProviders(maxRows int) script.Providers {
	var p script.Providers
	if s.Data != nil {
		p.Data = hosts.NewDataReader(hosts.DataDeps{Runtime: s.Data}, hosts.DataOptions{MaxTotalRows: maxRows})
	}
	p.Query = hosts.NewQuerier(hosts.QueryDeps{}) // orders/positions/balance: unavailable until injected
	return p
}

// SubmitScriptRun queues a research/ui script run as a task-center task.
func (s *Handlers) SubmitScriptRun(ctx context.Context, req ScriptRunRequest) (*ScriptRunView, error) {
	view, err := s.scriptRuns.Submit(ctx, req)
	return view, common.McpSubmissionError(common.FaultError(err))
}

func (s *Handlers) scriptRunTask(ctx context.Context, id int64) (*ormu.Task, error) {
	task, err := s.scriptRuns.Task(ctx, id)
	return task, common.FaultError(err)
}

// ScriptRunStatus returns the task status and reproduction summary.
func (s *Handlers) ScriptRunStatus(ctx context.Context, id int64) (*ScriptRunView, error) {
	view, err := s.scriptRuns.Status(ctx, id)
	return view, common.FaultError(err)
}

func (s *Handlers) CanCancelScriptRun(id int64) bool { return s.scriptRuns.CanCancel(id) }

// CancelScriptRun cancels a run executing in this process.
func (s *Handlers) CancelScriptRun(ctx context.Context, id int64) (*ScriptRunView, error) {
	view, err := s.scriptRuns.Cancel(ctx, id)
	return view, common.FaultError(err)
}

// ScriptRunResult serves a finished run in cursor pages of its rows.
func (s *Handlers) ScriptRunResult(ctx context.Context, id int64, offset, limit int) (*ScriptRunPage, error) {
	page, err := s.scriptRuns.Result(ctx, id, offset, limit)
	return page, common.FaultError(err)
}

// submitScriptTask turns a scriptmcp.RunRequest into a script_run task.
func (s *Handlers) submitScriptTask(ctx context.Context, req scriptmcp.RunRequest) (string, error) {
	env := s.scriptEnv()
	if env == nil {
		return "", fiber.NewError(fiber.StatusServiceUnavailable, "script environment is unavailable")
	}
	var engine scriptmcp.Engine = env.Engine
	if engine == nil {
		engine = scriptmcp.DefaultEngine()
	}
	source, name := req.Source, req.Name
	if source == "" {
		if name == "" || env.Store == nil {
			return "", fiber.NewError(fiber.StatusBadRequest, "provide script source or a stored script name")
		}
		v, err := env.Store.Get(ctx, name, req.Version)
		if err != nil {
			return "", fiber.NewError(fiber.StatusNotFound, "script not found: "+fail.Bounded(err.Error()))
		}
		source = v.Source
		if req.Hash != "" && req.Hash != v.Hash {
			return "", fiber.NewError(fiber.StatusConflict, "stored script hash differs from the pinned hash")
		}
	}
	if name == "" {
		name = "adhoc"
	}
	prog, err := engine.Compile(name, source, script.Slot(req.Slot))
	if err != nil {
		return "", err
	}
	if req.Hash != "" && req.Source != "" && req.Hash != prog.Hash {
		return "", fiber.NewError(fiber.StatusConflict, "script hash differs from the pinned hash")
	}
	granted := env.Ceiling
	if granted == nil {
		granted = []script.Capability{script.CapDataRead, script.CapQuery}
	}
	asOf := req.AsOfMS
	if asOf <= 0 {
		asOf = time.Now().UnixMilli()
		if env.Now != nil {
			asOf = env.Now().UnixMilli()
		}
	}
	key := req.IdempotencyKey
	if key == "" {
		key = fmt.Sprintf("auto-%d", time.Now().UnixNano())
	}
	run := ScriptRunRequest{Key: key, Program: prog, Params: req.Params, Input: req.Input, AsOfMS: asOf,
		Granted: granted, Providers: env.Providers}
	view, err := s.SubmitScriptRun(ctx, run)
	if err != nil {
		return "", err
	}
	return strconv.FormatInt(view.TaskID, 10), nil
}
