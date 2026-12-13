package live

import (
	"context"
	"sync"

	trd "github.com/banbox/banbot/biz/trader"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/sched"
	"github.com/banbox/banexg/errs"
)

// LiveShell is the shell an execution-backed robot borrows from the live
// package: it holds the handle of the dashboard API server (started by the
// entry through a WebAPIStarter), the runtime scheduler handle and the shutdown
// phases. It places no orders and drives no data provider; the
// legacy live order stack that used to run here (LiveOrderMgr, Init/Run) was
// removed, see doc/project/05_biz_orders_live.md.
type LiveShell struct {
	trd.Trader
	dataDeps                  *data.RuntimeDeps
	apiServer                 SeriesPublisher
	scheduler                 sched.Scheduler
	runtime                   RuntimeLifecycle
	shutdownLock              sync.Mutex
	shutdownJoins             []func()
	shutdownStops             []func()
	shutdownStarted           bool
	nowMSFn                   func() int64
	dashboardLifecycleAccount string
	dashboardLifecycleJournal *lifecycle.Journal
	dashboardLifecycleOwner   func(context.Context) *lifecycle.Snapshot
}

// ShellStartupFunc is invoked by the entries once the trader exists and
// before the robot starts feeding data.
type ShellStartupFunc func(ctx context.Context, trader *LiveShell) error

// RuntimeLifecycle is the small lifecycle surface a live trader needs.
type RuntimeLifecycle interface {
	Context() context.Context
	OnClose(func())
	OnCloseWait(func())
}

// runtimeShutdownLifecycle keeps component join callbacks in the trader's
// explicit shutdown phase. Runtime.OnCloseWait registration order is otherwise
// coupled to startup timing.
type runtimeShutdownLifecycle struct {
	owner *LiveShell
}

// SetDashboardLifecycle binds the read-only account timeline before StartWebAPI.
func (t *LiveShell) SetDashboardLifecycle(account string, journal *lifecycle.Journal, owner func(context.Context) *lifecycle.Snapshot) {
	t.dashboardLifecycleAccount = account
	t.dashboardLifecycleJournal = journal
	t.dashboardLifecycleOwner = owner
}

func (l *runtimeShutdownLifecycle) DashboardLifecycle(account string) (*lifecycle.Journal, func(context.Context) *lifecycle.Snapshot) {
	t := l.owner
	if account != t.dashboardLifecycleAccount {
		return nil, nil
	}
	return t.dashboardLifecycleJournal, t.dashboardLifecycleOwner
}

func (l *runtimeShutdownLifecycle) Context() context.Context {
	if l == nil || l.owner == nil || l.owner.runtime == nil {
		return nil
	}
	return l.owner.runtime.Context()
}

func (l *runtimeShutdownLifecycle) OnClose(call func()) {
	if l == nil || l.owner == nil || l.owner.runtime == nil || call == nil {
		return
	}
	// The callback is registered with both the runtime cancellation phase and
	// the trader's explicit stop phase. Keep one logical callback idempotent so
	// either phase can own execution without double-stopping a component.
	var once sync.Once
	onceCall := func() {
		once.Do(call)
	}
	l.owner.registerShutdownStop(onceCall)
	l.owner.runtime.OnClose(onceCall)
}

func (l *runtimeShutdownLifecycle) OnCloseWait(call func()) {
	if l == nil || l.owner == nil {
		return
	}
	l.owner.registerShutdownJoin(call)
}

// NewShell binds the trader shell to one explicit
// runtime. The lifecycle must come from the same dependency owner.
func NewShell(deps *biz.RuntimeDeps) (*LiveShell, *errs.Error) {
	boundTrader, err := trd.NewTrader(deps)
	if err != nil {
		return nil, err
	}
	lifecycle, ok := deps.Callbacks.(RuntimeLifecycle)
	if !ok {
		return nil, errs.NewMsg(core.ErrRunTime, "explicit live runtime callback owner must provide its lifecycle")
	}
	trader := &LiveShell{Trader: boundTrader}
	bound := trader.RuntimeDependencies()
	if err := validateShellRuntimeDeps(bound); err != nil {
		return nil, err
	}
	trader.dataDeps = bound.DataDeps()
	if trader.dataDeps.IdentityErr != nil {
		return nil, errs.New(core.ErrRunTime, trader.dataDeps.IdentityErr)
	}
	return bindShellRuntime(trader, lifecycle), nil
}

func bindShellRuntime(trader *LiveShell, lifecycle RuntimeLifecycle) *LiveShell {
	if lifecycle != nil {
		trader.runtime = lifecycle
		if owner, ok := lifecycle.(interface{ Scheduler() sched.Scheduler }); ok {
			trader.scheduler = owner.Scheduler()
		}
		if trader.scheduler == nil {
			if deps := trader.RuntimeDependencies(); deps != nil {
				trader.scheduler = deps.Scheduler
			}
		}
		lifecycle.OnCloseWait(trader.runShutdownPhases)
	}
	return trader
}

func validateShellRuntimeDeps(deps *biz.RuntimeDeps) *errs.Error {
	if deps == nil {
		return errs.NewMsg(core.ErrRunTime, "explicit live runtime requires runtime dependencies")
	}
	if deps.Markets.Len() == 0 {
		return errs.NewMsg(core.ErrRunTime, "explicit live runtime requires markets")
	}
	return nil
}

// SeriesPublisher is the dashboard server surface the shell drives: it pushes
// one live row to the subscribers.
type SeriesPublisher interface {
	PublishSeries(msg *dataspider.SeriesMsg)
}

// ShellLifecycle is what a dashboard server registers its stop and join
// callbacks with. The shell also answers DashboardLifecycle(account) on it.
type ShellLifecycle interface {
	OnClose(func())
	OnCloseWait(func())
}

// WebAPIStarter starts the dashboard API server of one runtime. The entry owns
// the web server: live never imports it. A disabled api_server returns a nil
// publisher and no error.
type WebAPIStarter func(lifecycle ShellLifecycle, deps *biz.RuntimeDeps) (SeriesPublisher, *errs.Error)

// StartWebAPI starts the dashboard API of an execution-backed robot through
// start: it drives its own provider and order manager and only borrows the
// shell for its API server handle and shutdown phases. A nil start is a no-op.
func (t *LiveShell) StartWebAPI(start WebAPIStarter) *errs.Error {
	deps := t.RuntimeDependencies()
	if deps == nil {
		return errs.NewMsg(core.ErrBadConfig, "web api requires a runtime-bound trader")
	}
	if start == nil {
		return nil
	}
	server, err := start(&runtimeShutdownLifecycle{owner: t}, deps)
	if err != nil {
		return err
	}
	t.apiServer = server
	return nil
}

// PublishSeries pushes one live row to dashboard subscribers. It is the
// observer an execution-backed runtime connects to its feed; without a running
// API server it does nothing.
func (t *LiveShell) PublishSeries(msg *dataspider.SeriesMsg) {
	if t != nil && t.apiServer != nil && msg != nil {
		t.apiServer.PublishSeries(msg)
	}
}

func (t *LiveShell) currentTimeMS() int64 {
	if t.nowMSFn != nil {
		return t.nowMSFn()
	}
	if t.dataDeps != nil && t.dataDeps.Clock != nil {
		return t.dataDeps.Clock.TimeMS()
	}
	return t.TimeMS()
}

func (t *LiveShell) schedulerForRun() sched.Scheduler {
	if t == nil {
		return nil
	}
	return t.scheduler
}

func (t *LiveShell) registerShutdownJoin(call func()) {
	if t == nil || call == nil {
		return
	}
	t.shutdownLock.Lock()
	if t.shutdownStarted {
		t.shutdownLock.Unlock()
		call()
		return
	}
	t.shutdownJoins = append(t.shutdownJoins, call)
	t.shutdownLock.Unlock()
}

func (t *LiveShell) registerShutdownStop(call func()) {
	if t == nil || call == nil {
		return
	}
	t.shutdownLock.Lock()
	if t.shutdownStarted {
		t.shutdownLock.Unlock()
		call()
		return
	}
	t.shutdownStops = append(t.shutdownStops, call)
	t.shutdownLock.Unlock()
}

// stopAndJoinRegisteredResources closes every registered resource. Stops run
// before joins so callbacks cannot admit new work while a wait is in progress.
func (t *LiveShell) stopAndJoinRegisteredResources() {
	if t == nil {
		return
	}
	t.shutdownLock.Lock()
	stops := append([]func(){}, t.shutdownStops...)
	joins := append([]func(){}, t.shutdownJoins...)
	t.shutdownStops = nil
	t.shutdownJoins = nil
	t.shutdownLock.Unlock()
	for i := len(stops) - 1; i >= 0; i-- {
		if stops[i] != nil {
			stops[i]()
		}
	}
	for i := len(joins) - 1; i >= 0; i-- {
		if joins[i] != nil {
			joins[i]()
		}
	}
}

// runShutdownPhases is the sole runtime wait hook: it stops the registered
// components, then joins them.
func (t *LiveShell) runShutdownPhases() {
	if t == nil {
		return
	}
	t.shutdownLock.Lock()
	if t.shutdownStarted {
		t.shutdownLock.Unlock()
		return
	}
	t.shutdownStarted = true
	t.shutdownLock.Unlock()
	t.stopAndJoinRegisteredResources()
}
