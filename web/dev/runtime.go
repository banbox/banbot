package dev

import (
	"context"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/web/connect"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/scriptmcp"
	wdata "github.com/banbox/banbot/web/workspace/data"
	"github.com/banbox/banbot/web/workspace/deploy"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/pkg"
	"github.com/banbox/banbot/web/workspace/report"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/banbox/banbot/web/workspace/scriptrun"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/banbox/banbot/web/wshub"
	"github.com/banbox/banexg/errs"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
)

// DevServer owns mutable developer-web state for one configured runtime.
// Route migration can bind existing handlers to this instance incrementally.
type DevServer struct {
	Data         *data.RuntimeDeps
	configPaths  []string
	agentWrite   bool
	setupOnly    bool
	setupArgs    *config.CmdArgs
	webBasic     bool
	mcpURL       string
	researchRoot string
	btExecutor   sched.Executor

	// lazy holds per-server state built on first use (no process-wide caches).
	lazy struct {
		mu      sync.Mutex
		script  *scriptmcp.Env
		connect *connect.Service
		audit   *wdata.AuditReader
		project *editor.Project
		sqlite  *sqlitex.Registry
	}

	maintenance       DataToolsRunner
	backtestPreflight func(*config.RunSpec) error
	inspectBacktest   func(*config.RunSpec) (*common.BacktestInspection, error)
	deployment        deploy.Paper
	packages          pkg.Service
	mcpWrites         common.McpIdem

	ctx            context.Context
	cancel         context.CancelFunc
	wg             sync.WaitGroup
	sched          *sched.Scheduler
	scriptRuns     *scriptrun.Runner
	notify         chan *ormu.Task // the scheduler queue, kept as a field for the submitters and tests
	reportOnce     sync.Once
	reportSvc      *report.Service
	dataTools      common.DataToolsManager
	factorResearch factorResearchService
	draftSecrets   wresearch.DraftSecrets

	wsMu    sync.RWMutex
	stopped atomic.Bool
	status  common.ServerStatus
	wsHub   *wshub.Hub[string]
	buildMu sync.Mutex
}

// DevDeps is the typed construction contract supplied by the entry layer.
type DevDeps struct {
	Data        *data.RuntimeDeps
	ConfigPaths []string
	SetupOnly   bool
	SetupArgs   *config.CmdArgs
	Maintenance DataToolsRunner
	// BacktestPreflight validates engine configuration without opening services.
	BacktestPreflight func(*config.RunSpec) error
	InspectBacktest   func(*config.RunSpec) (*common.BacktestInspection, error)
	DeploymentConfig  *config.RunSpec
	InspectPaper      func(context.Context, *config.RunSpec, string) []deploy.Check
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
	parent := context.Background()
	if deps.Data != nil && deps.Data.Core != nil {
		parent = deps.Data.Core.Context()
	}
	ctx, cancel := context.WithCancel(parent)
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
	s := &DevServer{Data: deps.Data,
		configPaths: append([]string(nil), deps.ConfigPaths...),
		setupOnly:   deps.SetupOnly,
		setupArgs:   setupArgs,
		maintenance: deps.Maintenance, backtestPreflight: deps.BacktestPreflight, ctx: ctx, cancel: cancel,
		inspectBacktest: deps.InspectBacktest,
		wsHub:           wshub.New[string](wshub.Options{})}
	s.BtExecutor = deps.BacktestExecutor
	s.packages.Deps = s.packageDeps()
	s.initDeployment(deps.DeploymentConfig, deps.InspectPaper)
	s.Sched = s.newScheduler()
	s.Notify = s.Sched.Queue()
	s.scriptRuns = s.newScriptRunner()
	return s
}

func (s *DevServer) Stop() {
	if s == nil {
		return
	}
	// Maintenance admission registers in the wait group under this lock.
	s.Tools.Mu.Lock()
	firstStop := s.Stopped.CompareAndSwap(false, true)
	s.Tools.Mu.Unlock()
	if !firstStop {
		return
	}
	if s.Cancel != nil {
		s.Cancel()
	}
	s.deployment.Runs.Close()
	s.WsHub.Close()
}

func (s *DevServer) Join() {
	if s != nil {
		s.Wg.Wait()
		s.SqliteRegistry().Close()
	}
}
