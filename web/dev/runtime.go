package dev

import (
	"context"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/dev/deploy"
	"github.com/banbox/banbot/web/dev/editor"
	"github.com/banbox/banbot/web/dev/research"
	"github.com/banbox/banbot/web/dev/tasks"
	wdeploy "github.com/banbox/banbot/web/workspace/deploy"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/banbox/banexg/errs"
)

// DevServer composes the developer-web domains over one shared Core: each domain package owns its
// handlers and holds only the peers it reads.
type DevServer struct {
	*common.Core
	data     *ddata.Handlers
	editor   *editor.Handlers
	backtest *backtest.Handlers
	research *research.Handlers
	tasks    *tasks.Handlers
	deploy   *deploy.Handlers
}

// DevDeps is the typed construction contract supplied by the entry layer.
type DevDeps struct {
	Data        *data.RuntimeDeps
	ConfigPaths []string
	SetupOnly   bool
	// SetupReason says why a setup-only server could not start fully; safe to show to a client.
	SetupReason string
	SetupArgs   *config.LoadOptions
	// RequestEnv is what ${VAR} in configuration supplied by a request may read; the zero value rejects
	// references, so request text cannot read the server environment unless the operator opted in.
	RequestEnv  config.EnvPolicy
	Maintenance ddata.DataToolsRunner
	// BacktestPreflight validates engine configuration without opening services.
	BacktestPreflight func(*config.Spec) error
	InspectBacktest   func(*config.Spec) (*common.BacktestInspection, error)
	DeploymentConfig  *config.Spec
	InspectPaper      func(context.Context, *config.Spec, []string) []wdeploy.Check
	// BacktestExecutor runs queued backtests inside the server process; nil (the default) keeps one child
	// process per backtest.
	BacktestExecutor sched.Executor
	// Scripts is the script store set the process owner shares with its live and backtest hosts; nil gives the
	// server a set of its own.
	Scripts *script.SharedSet
}

func NewDevServer(deps DevDeps) (*DevServer, *errs.Error) {
	if err := devapi.CheckRuntime(deps.Data, deps.SetupOnly); err != nil {
		return nil, err
	}
	return newDevServer(deps), nil
}

func newDevServer(deps DevDeps) *DevServer {
	core := common.NewCore(deps.Data, deps.ConfigPaths, deps.SetupOnly, devapi.CloneSetupArgs(deps.SetupArgs), deps.BacktestExecutor)
	core.Scripts = deps.Scripts
	core.RequestEnv = deps.RequestEnv
	core.SetupReason = deps.SetupReason
	s := &DevServer{Core: core}
	s.data = ddata.New(core, deps.Maintenance)
	s.backtest = backtest.New(core, deps.BacktestPreflight, deps.InspectBacktest)
	s.editor = editor.New(core, s.data)
	s.research = research.New(core, s.backtest)
	s.tasks = tasks.New(core, s.data, s.editor)
	s.deploy = deploy.New(core, s.backtest, s.research, s.editor, deps.DeploymentConfig, deps.InspectPaper)
	return s
}

// Stop cancels the server and closes the managed deployments before the WebSocket hub.
func (s *DevServer) Stop() {
	if s != nil {
		s.Core.Stop(s.deploy.Close)
	}
}
