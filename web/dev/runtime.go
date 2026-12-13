package dev

import (
	"context"
	"maps"
	"slices"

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
	SetupArgs   *config.CmdArgs
	Maintenance ddata.DataToolsRunner
	// BacktestPreflight validates engine configuration without opening services.
	BacktestPreflight func(*config.RunSpec) error
	InspectBacktest   func(*config.RunSpec) (*common.BacktestInspection, error)
	DeploymentConfig  *config.RunSpec
	InspectPaper      func(context.Context, *config.RunSpec, string) []wdeploy.Check
	// BacktestExecutor runs queued backtests inside the server process; nil keeps one child process per backtest.
	BacktestExecutor sched.Executor
}

func NewDevServer(deps DevDeps) (*DevServer, *errs.Error) {
	if deps.Data == nil || deps.Data.Config == nil || deps.Data.Config.DataDir == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "dev runtime configuration and data directory are required")
	}
	if !deps.SetupOnly && (deps.Data.Storage == nil || deps.Data.Symbols == nil || deps.Data.Core == nil || deps.Data.Clock == nil || deps.Data.Catalog == nil || deps.Data.Markets.Len() == 0) {
		return nil, errs.NewMsg(errs.CodeParamRequired, "complete dev runtime dependencies are required")
	}
	return newDevServer(deps), nil
}

func newDevServer(deps DevDeps) *DevServer {
	var setupArgs *config.CmdArgs
	if deps.SetupArgs != nil {
		copied := *deps.SetupArgs
		copied.Configs = slices.Clone(copied.Configs)
		copied.ExplicitFlags = maps.Clone(copied.ExplicitFlags)
		copied.Pairs = slices.Clone(copied.Pairs)
		copied.TimeFrames = slices.Clone(copied.TimeFrames)
		copied.Tables = slices.Clone(copied.Tables)
		setupArgs = &copied
	}
	core := common.NewCore(deps.Data, deps.ConfigPaths, deps.SetupOnly, setupArgs, deps.BacktestExecutor)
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
