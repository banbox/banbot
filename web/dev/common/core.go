// Package common holds the runtime services every dev domain package shares: the data runtime, paths, the
// SQLite registry, the task scheduler handle, the status/WebSocket broadcast and the report service.
// Domain packages (data, editor, backtest, research, tasks, deploy) embed *Core in their handler structs.
package common

import (
	"context"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/workspace/devapi"
	"github.com/banbox/banbot/web/workspace/devws"
	"github.com/banbox/banbot/web/workspace/editor"
	"github.com/banbox/banbot/web/workspace/report"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

// Core is the shared state of one developer-web server.
type Core struct {
	Data        *data.RuntimeDeps
	ConfigPaths []string
	AgentWrite  bool
	SetupOnly   bool
	SetupArgs   *config.LoadOptions
	// RequestEnv is the ${VAR} policy of configuration a request supplies (inline editor files, drafts).
	RequestEnv config.EnvPolicy
	// SetupReason says why a setup-only server could not start fully.
	SetupReason string
	WebBasic    bool
	McpURL      string
	BtExecutor  sched.Executor
	// Scripts is the script store set shared with the process owner's other hosts; nil gives the server a set of its own.
	Scripts *script.SharedSet

	// Lazy holds per-server state built on first use (no process-wide caches).
	Lazy struct {
		mu      sync.Mutex
		Project *editor.Project
		sqlite  *sqlitex.Registry
	}

	McpWrites devapi.McpIdem

	// LoadTaskView renders the MCP status view of a task; the backtest domain installs it.
	LoadTaskView func(ctx context.Context, task *ormu.Task) (any, error)

	Ctx        context.Context
	Cancel     context.CancelFunc
	Wg         sync.WaitGroup
	Sched      *sched.Scheduler
	Notify     chan *ormu.Task // the scheduler queue, kept as a field for the submitters and tests
	ReportOnce sync.Once
	ReportSvc  *report.Service
	// Tools serializes maintenance work (data tools, script runs) and gates admission against Stop.
	Tools        DataToolsManager
	DraftSecrets wresearch.DraftSecrets

	Stopped    atomic.Bool
	devws.Feed // status, hub and WebSocket publishing
}

// NewCore builds the shared state around the data runtime. The scheduler is attached by the backtest domain.
func NewCore(deps *data.RuntimeDeps, configPaths []string, setupOnly bool, setupArgs *config.LoadOptions, executor sched.Executor) *Core {
	parent := context.Background()
	if deps != nil && deps.Core != nil {
		parent = deps.Core.Context()
	}
	ctx, cancel := context.WithCancel(parent)
	s := &Core{Data: deps, ConfigPaths: append([]string(nil), configPaths...), SetupOnly: setupOnly, SetupArgs: setupArgs,
		BtExecutor: executor, Ctx: ctx, Cancel: cancel}
	s.Feed.Init(s.Logger)
	return s
}

// Admit registers one unit of background work in the wait group unless the server is stopping; done releases it.
func (s *Core) Admit() (done func(), ok bool) {
	s.Tools.Mu.Lock()
	defer s.Tools.Mu.Unlock()
	if s.Stopped.Load() {
		return nil, false
	}
	s.Wg.Add(1)
	return s.Wg.Done, true
}

// Stop cancels the server context once; before runs after the cancel and ahead of the WebSocket hub close.
func (s *Core) Stop(before ...func()) {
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
	for _, fn := range before {
		fn()
	}
	s.WsHub.Close()
}

// Join waits for background work and closes the SQLite pools.
func (s *Core) Join() {
	if s != nil {
		s.Wg.Wait()
		s.SqliteRegistry().Close()
	}
}
