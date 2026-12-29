package entry

import (
	"context"
	"errors"
	"sync"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datalive "github.com/banbox/banbot/data/live"
	datasource "github.com/banbox/banbot/data/source"
	"github.com/banbox/banbot/entry/preflight"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banbot/orm"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/web"
	"github.com/banbox/banexg/errs"
)

// Stage is one fixed step of a launch. A launch runs the stages in this order and skips the ones its plan has no
// service for: open session (the caller opens the session) -> resolve plan (NewRunPlan) -> compose runtime ->
// attach (notifications, logger, config warnings) -> verify -> sync -> prepare -> bind -> start -> run ->
// shutdown. Run is owned by the engine path; Shutdown is LiveHandle.Shutdown.
type Stage string

const (
	StageCompose  Stage = "compose"
	StageAttach   Stage = "attach"
	StageVerify   Stage = "verify"
	StageSync     Stage = "sync"
	StagePrepare  Stage = "prepare"
	StageBind     Stage = "bind"
	StageStart    Stage = "start"
	StageRun      Stage = "run"
	StageShutdown Stage = "shutdown"
)

// LaunchHooks replace the stage implementations; nil keeps the default. They are the test doubles of a launch:
// no package-level variable is overwritten.
type LaunchHooks struct {
	// Verify is the startup account check of an embedded robot (default preflight.VerifyLiveAccounts).
	Verify func(*biz.RuntimeDeps) error
	// Sync is the runtime market sync (default explicitEntrySession.syncRuntime).
	Sync func(ctx context.Context, rt *runtimepkg.Runtime) *errs.Error
	// StartWeb starts the dashboard API (default web.StartApi).
	StartWeb runtimepkg.WebAPIStarter
	// Trace receives every stage when it begins.
	Trace func(Stage)
}

// Launcher executes the launch stages of one plan for the runtimes of one session. Live robots and the
// back-test family are profiles of the same launcher.
type Launcher struct {
	Session *explicitEntrySession
	Plan    RunPlan
	Hooks   LaunchHooks
}

// liveServices derives the services of a live launch from its topology.
func liveServices(t Topology) Services {
	return Services{Profiles: true, Notifier: true, Crons: true, Dashboard: true, VerifyAccounts: t != TopologyHub}
}

// launcher returns the launcher of a plan, carrying the session's stage hooks.
func (s *explicitEntrySession) launcher(plan RunPlan) *Launcher {
	return &Launcher{Session: s, Plan: plan, Hooks: s.hooks}
}

// liveLauncher is the launcher of a live robot of the given topology.
func (s *explicitEntrySession) liveLauncher(t Topology) *Launcher {
	return s.launcher(RunPlan{Command: CommandTrade, Profile: ProfileLive, Topology: t, Services: liveServices(t)})
}

func (l *Launcher) trace(stage Stage) {
	if l.Hooks.Trace != nil {
		l.Hooks.Trace(stage)
	}
}

// StartProfiles starts the session's CPU/memory profilers when the plan asks for them.
func (l *Launcher) StartProfiles() *errs.Error {
	if !l.Plan.Services.Profiles {
		return nil
	}
	return l.Session.startProfiles()
}

// LiveRobot describes one execution-backed robot runtime. The engine specific work is carried by the hooks; the
// launcher owns the order and the teardown.
type LiveRobot struct {
	Account  string
	Snapshot *config.Spec
	Options  runtimepkg.Options
	Symbols  map[int32]*orm.Instrument
	Journal  *lifecycle.Journal
	// LifecycleOwner reads the account's lifecycle from the Hub (nil for an embedded account owner).
	LifecycleOwner func(context.Context) *lifecycle.Snapshot
	Startup        runtimepkg.ShellStartupFunc
	// AfterCompose runs right after the runtime exists; the returned release runs before the runtime shuts down.
	AfterCompose func(rt *runtimepkg.Runtime) (release func(), err error)
	// Prepare is the account bring-up of an embedded robot, after the market sync.
	Prepare func(rt *runtimepkg.Runtime) error
	// BindJobs binds the time-series jobs of the robot (nil = none).
	BindJobs func(rt *runtimepkg.Runtime) error
}

// LiveHandle is a started robot: its runtime and shell. Shutdown tears everything down in reverse order of
// creation and is safe to call once.
type LiveHandle struct {
	Runtime  *runtimepkg.Runtime
	Shell    *runtimepkg.LiveShell
	cleanups []func()
}

func (h *LiveHandle) push(fn func()) { h.cleanups = append(h.cleanups, fn) }

// Shutdown runs the registered teardown steps, last registered first.
func (h *LiveHandle) Shutdown() {
	for i := len(h.cleanups) - 1; i >= 0; i-- {
		h.cleanups[i]()
	}
	h.cleanups = nil
}

// Open runs the compose -> attach -> verify -> sync -> prepare -> bind -> start stages of a live robot and
// returns the started handle. On error everything created so far is already shut down.
func (l *Launcher) Open(ctx context.Context, robot LiveRobot) (handle *LiveHandle, err error) {
	h := &LiveHandle{}
	defer func() {
		if err != nil {
			h.Shutdown()
			handle = nil
		}
	}()
	s := l.Session
	l.trace(StageCompose)
	rt, composeErr := s.process.NewRuntime(robot.Options)
	if composeErr != nil {
		return nil, composeErr
	}
	h.Runtime = rt
	h.push(rt.Shutdown)
	if robot.AfterCompose != nil {
		release, afterErr := robot.AfterCompose(rt)
		if afterErr != nil {
			return nil, afterErr
		}
		if release != nil {
			h.push(release)
		}
	}
	l.trace(StageAttach)
	if l.Plan.Services.Notifier {
		h.push(attachRuntimeNotifications(rt))
	}
	rt.Core.SetLogFile(s.logOptions.File)
	warnIgnoredExecutionConfig(robot.Snapshot.View())
	l.trace(StageVerify)
	if l.Plan.Services.VerifyAccounts {
		// Embedded mode holds the account credentials. The execution-backed order managers do not honour
		// AccountConfig.NoTrade, so a failed check stops the robot (fail closed) instead of silently trading a
		// misconfigured account. Hub robots hold no credentials: the Hub account owner verifies its accounts.
		err = l.verify(rt.BizDeps())
		// the robots of a run start concurrently: none goes on before every account passed its check
		gateErr := s.verifyGate.pass(ctx, err == nil)
		if err != nil {
			return nil, err
		}
		if gateErr != nil {
			return nil, gateErr
		}
	}
	for _, symbol := range robot.Symbols {
		if cacheErr := rt.Symbols.CacheChecked(symbol); cacheErr != nil {
			return nil, cacheErr
		}
	}
	l.trace(StageSync)
	if syncErr := l.sync(ctx, rt); syncErr != nil {
		return nil, syncErr
	}
	l.trace(StagePrepare)
	if robot.Prepare != nil {
		if err = robot.Prepare(rt); err != nil {
			return nil, err
		}
	}
	l.trace(StageBind)
	if robot.BindJobs != nil {
		if err = bindTimeSeriesJobs(func() error { return robot.BindJobs(rt) }); err != nil {
			return nil, err
		}
	}
	l.trace(StageStart)
	if err = l.startShell(ctx, h, robot); err != nil {
		return nil, err
	}
	if l.Plan.Services.Notifier {
		h.push(startFreezeWatch(ctx, rt, robot.Account))
	}
	return h, nil
}

// verifyGate is the barrier of one live run between the account check of its robots and everything after it
// (market sync, account bring-up, order recovery, jobs, dashboard): every robot reports the outcome of its check
// and goes on only when all of them passed. One failure, or the end of the run, releases the others with an error.
type verifyGate struct {
	mu      sync.Mutex
	pending int
	failed  bool
	done    chan struct{}
	closed  bool
}

// newVerifyGate is the gate of a run of n robots.
func newVerifyGate(n int) *verifyGate {
	return &verifyGate{pending: n, done: make(chan struct{})}
}

// pass reports the outcome of one robot's account check and, for a robot that passed, waits for the others. A
// nil gate (a robot launched on its own) lets the robot through.
func (g *verifyGate) pass(ctx context.Context, ok bool) error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	g.pending--
	g.failed = g.failed || !ok
	if (g.failed || g.pending <= 0) && !g.closed {
		g.closed = true
		close(g.done)
	}
	g.mu.Unlock()
	if !ok {
		return nil
	}
	select {
	case <-g.done:
	case <-ctx.Done():
		return ctx.Err()
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.failed {
		return startfail.Refuse(errors.New("live account check: another account of this run failed its check, no account starts"), "account_check_peer_failed", nil)
	}
	return nil
}

func (l *Launcher) verify(deps *biz.RuntimeDeps) error {
	if l.Hooks.Verify != nil {
		return l.Hooks.Verify(deps)
	}
	return preflight.VerifyLiveAccounts(deps)
}

func (l *Launcher) sync(ctx context.Context, rt *runtimepkg.Runtime) *errs.Error {
	if l.Hooks.Sync != nil {
		return l.Hooks.Sync(ctx, rt)
	}
	return l.Session.syncRuntime(ctx, rt)
}

// startShell builds the live shell of the runtime, installs the scripts, starts the dashboard, runs the caller's
// startup callback and announces the start. Scripts are installed before the dashboard: its MCP registry is
// built there. *errs.Error values stay in dedicated variables so a nil pointer never becomes a non-nil error.
func (l *Launcher) startShell(ctx context.Context, h *LiveHandle, robot LiveRobot) error {
	rt := h.Runtime
	shell, shellErr := runtimepkg.NewShell(rt.BizDeps())
	if shellErr != nil {
		return shellErr
	}
	h.Shell = shell
	if l.Plan.Services.Dashboard {
		if err := l.Session.sessionRoot().startScriptHost(shell); err != nil {
			return err
		}
		// The dashboard reads this runtime's projected orders and archived history.
		shell.SetDashboardLifecycle(robot.Account, robot.Journal, robot.LifecycleOwner)
		if apiErr := shell.StartWebAPI(l.webStarter(robot)); apiErr != nil {
			return apiErr
		}
	}
	if robot.Startup != nil {
		if err := robot.Startup(ctx, shell); err != nil {
			return err
		}
	}
	rt.NotifyStarted()
	return nil
}

func (l *Launcher) webStarter(robot LiveRobot) runtimepkg.WebAPIStarter {
	if l.Hooks.StartWeb != nil {
		return l.Hooks.StartWeb
	}
	server := l.Session.dashboardServer(robot.Snapshot, robot.Account)
	return func(lifecycle runtimepkg.ShellLifecycle, deps *biz.RuntimeDeps) (runtimepkg.SeriesPublisher, *errs.Error) {
		attachment, err := server.Attach(lifecycle, deps)
		if err != nil || attachment == nil {
			return nil, err
		}
		if service := runtimepkg.AdviceOf(deps); service != nil {
			attachment.BindAdvice(dashboardAdvice{service})
		}
		return attachment, nil
	}
}

// dashboardServer is the dashboard API server of the run: one per session, shared by the robots of every account
// of the run. The process view it authenticates against holds the run's accounts (the plan's, else the robot's
// own) and the api_server section; the port is bound once by the first robot that attaches.
func (s *explicitEntrySession) dashboardServer(snapshot *config.Spec, account string) *web.Server {
	s.dashMu.Lock()
	defer s.dashMu.Unlock()
	if s.dash == nil {
		s.dash = web.NewServer(dashboardProcessView(snapshot.View(), s.dashAccounts, account))
	}
	return s.dash
}

// dashboardProcessView is the slice of the root configuration the shared dashboard needs: the accounts the run
// serves (with their dashboard credentials), the api_server section and the bot name.
func dashboardProcessView(root *config.Config, accounts []string, fallback string) *config.Config {
	if root == nil {
		return nil
	}
	if len(accounts) == 0 {
		accounts = []string{fallback}
	}
	view := &config.Config{Name: root.Name, APIServer: accountDashboardConfig(root, ""), Accounts: map[string]*config.AccountConfig{}}
	for _, name := range accounts {
		if acc := root.Accounts[name]; acc != nil {
			view.Accounts[name] = acc
		}
	}
	return view
}

// StartCrons starts the maintenance jobs of a started robot when the plan asks for them. They are auxiliary: a
// failure is logged and never stops trading.
func (l *Launcher) StartCrons(h *LiveHandle, provider *datalive.LiveProvider, subs []*series.DataSub) {
	if l.Plan.Services.Crons {
		startExecutionRobotCrons(h.Runtime, h.Shell, provider, subs)
	}
}

// withRuntime composes the runtime of a profile for the snapshot, runs fn and shuts the runtime down. The clock
// start comes from the profile (the time range start for replays, the wall clock otherwise).
func (s *explicitEntrySession) withRuntime(profile Profile, snapshot *config.Spec, fn func(*runtimepkg.Runtime) *errs.Error) *errs.Error {
	rt, err := s.openRuntime(profile, snapshot)
	if err != nil {
		return err
	}
	defer rt.Shutdown()
	return fn(rt)
}

// openRuntime composes the runtime of a profile; the caller owns rt.Shutdown.
func (s *explicitEntrySession) openRuntime(profile Profile, snapshot *config.Spec) (*runtimepkg.Runtime, *errs.Error) {
	if s == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime session is not configured")
	}
	if snapshot == nil || snapshot.View() == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "runtime snapshot is not configured")
	}
	startAt := profile.startMS(snapshot.View())
	if !profile.UsesVenues() {
		return s.newStorageRuntime(snapshot, profile.RunMode(), startAt)
	}
	return s.newRuntime(snapshot, profile.RunMode(), startAt)
}

// bindingCatalog is a fresh data catalog with the account-local sources of the binding.
func bindingCatalog(binding *FactorLiveBinding) (*datasource.DataSourceCatalog, error) {
	catalog, err := datasource.RuntimeCatalogFromRegisteredSources()
	if err != nil {
		return nil, err
	}
	for _, source := range binding.Sources {
		if err := catalog.RegisterDataSource(source); err != nil {
			return nil, err
		}
	}
	return catalog, nil
}

// liveAccountConfig is the configuration of one account's robot: the policies of the account and its dashboard.
func (s *explicitEntrySession) liveAccountConfig(snapshot *config.Spec, account string) *config.Config {
	root := snapshot.View()
	if s.runSpec == nil {
		return root
	}
	cfg := mixedLiveAccountConfig(root, account, mixedLivePolicies(s.runSpec, account))
	cfg.APIServer = accountDashboardConfig(root, account)
	return cfg
}

// liveRuntimeOptions are the runtime options every live robot shares; the caller adds its account owner or Hub
// wiring.
func (s *explicitEntrySession) liveRuntimeOptions(ctx context.Context, snapshot *config.Spec, cfg *config.Config, venue *accountVenue, catalog *datasource.DataSourceCatalog, sourceOptions datasource.SubscriptionPlanOptions) runtimepkg.Options {
	return runtimepkg.Options{Context: ctx, StartAt: btime.UTCStamp(), Logger: s.logger, Config: cfg, DataDir: snapshot.DataDir(), StrategyDir: snapshot.StrategyDir(), Mode: core.RunModeLive, Env: cfg.Env, Markets: s.accountMarkets(venue), Storage: s.storage, Catalog: catalog, SourcePlanOptions: sourceOptions, NetDisable: s.netDisable, DisplayLocation: snapshot.Location()}
}

// tsJobsBinder binds the time-series jobs of a binding to a runtime (nil without TS jobs).
func tsJobsBinder(binding *FactorLiveBinding) func(*runtimepkg.Runtime) error {
	if binding.TS == nil {
		return nil
	}
	return func(rt *runtimepkg.Runtime) error {
		if binding.TS.automatic {
			return loadMixedLiveJobs(rt, binding)
		}
		return rt.BindFactorTSJobs(binding.TS.Jobs, binding.TS.Subscriptions)
	}
}

// commandLauncher is the launcher of a non-trade command of the session's RunSpec.
func (s *explicitEntrySession) commandLauncher(command Command) *Launcher {
	plan, err := NewRunPlan(s.runSpec, command)
	if err != nil {
		// Only a session without a RunSpec cannot derive a plan: run without optional services.
		plan = RunPlan{Command: command}
	}
	return s.launcher(plan)
}
