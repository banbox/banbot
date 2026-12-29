package entry

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"io"
	"os"
	"sync/atomic"

	ords "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/internal/goroutine"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// liveOptions are the command inputs of a live run besides the RunSpec.
type liveOptions struct {
	// Provider overrides the configured factor live binding (--live-provider).
	Provider string
	// Out receives the factor decision events.
	Out io.Writer
	// Configs are pre-built factor strategies (embedders and tests); nil = derived from the RunSpec.
	Configs []runner.Config
}

// runTrade is the engine-agnostic live run: plan the engines of the RunSpec, open the session, bind every
// account with its engine and run one robot per account until the first ends. Embedded account owners and Hub
// robots share this driver; the engine decides what a binding and a robot are.
func runTrade(ctx context.Context, opts RunOptions, spec *config.Spec, startup runtimepkg.ShellStartupFunc, options liveOptions) error {
	engine, err := engineForSpec(spec)
	if err != nil {
		return err
	}
	plan, err := engine.Plan(spec, CommandTrade)
	if err != nil {
		return err
	}
	return runSupervised(ctx, &LiveEnv{Options: opts, Spec: spec, Plan: plan, Provider: options.Provider, Out: options.Out, Startup: startup, engine: engine, configs: options.Configs}, runLive)
}

func runLive(ctx context.Context, env *LiveEnv) (result error) {
	engine, ok := env.engine.(LiveEngine)
	if !ok {
		return fmt.Errorf("engine %s does not support live trading", env.engine.Name())
	}
	// every live run passes here; NewRunPlan checks only the ones it plans
	if env.Spec != nil {
		if err := env.Spec.View().ValidateAdviceLive(); err != nil {
			return err
		}
	}
	if err := engine.PrepareLive(env); err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// A standalone time-series run without hub_socket hosts its Hub in this process (hub_inprocess.go). The host
	// outlives the robots: it is closed after the session (the deferred calls run in reverse order).
	var hosted *inProcessHub
	var hostedExit atomic.Pointer[error]
	if env.hostsHubInProcess() {
		var hostErr error
		if hosted, hostErr = env.startInProcessHub(ctx, func(exit error) {
			hostedExit.CompareAndSwap(nil, &exit)
			cancel()
		}); hostErr != nil {
			return hostErr
		}
		defer func() {
			result = errors.Join(result, hosted.Close())
			if exit := hostedExit.Load(); exit != nil {
				result = errors.Join(result, *exit)
			}
		}()
		// a refusal the Hub only logs (a held sender lease, a baseline mismatch) is part of the start error
		defer func() {
			if result != nil {
				if failures := hosted.Failures(); failures != nil {
					result = errors.Join(result, failures)
				}
			}
		}()
	}
	var commands []string
	if env.Plan.LogName != "" {
		commands = append(commands, env.Plan.LogName)
	}
	openRobot := env.openRobot
	if openRobot == nil {
		openRobot = func(parent context.Context, spec *config.Spec) (*explicitEntrySession, *config.Spec, *errs.Error) {
			return openExplicitEntrySessionFromSpecContext(parent, env.Options.Process, spec, commands...)
		}
	}
	session, snapshot, openErr := openRobot(ctx, env.Spec)
	if openErr != nil {
		return openErr
	}
	env.Session, env.Snapshot = session, snapshot
	// registered first so that the shutdown messages of closeSession are still captured
	defer session.captureGlobalLog()()
	defer func() { result = errors.Join(result, env.closeSession()) }()
	if err := env.openVenues(); err != nil {
		return err
	}
	if profileErr := session.liveLauncher(env.topology()).StartProfiles(); profileErr != nil {
		return profileErr
	}
	// A panic in a goroutine of the run that no runtime owns (data feeds, Hub, spider) cancels the run, which then
	// shuts down in order and returns the panic, so the process exits non-zero after state is persisted.
	ctx, joinFault := bindRunFault(ctx, cancel)
	defer func() { result = joinFault(result) }()
	// every account is bound before any robot starts: no account trades while another binding can still fail
	for _, account := range env.Plan.Accounts {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := engine.BindLive(ctx, env, account); err != nil {
			return err
		}
	}
	env.prepareOrderHistory(ctx)
	return env.start(ctx, cancel, engine)
}

// noteOrderHistory records an account whose robot keeps a history in the order database (it runs TS policies).
func (e *LiveEnv) noteOrderHistory(account string, binding FactorLiveBinding) {
	if binding.TS == nil {
		return
	}
	if binding.Account.Account != "" {
		account = binding.Account.Account
	}
	e.historyAccounts = append(e.historyAccounts, account)
}

// prepareOrderHistory gives each account its history task before any robot starts. A failure is logged only: the
// robot retries for its own account and trades without history if that fails too.
func (e *LiveEnv) prepareOrderHistory(ctx context.Context) {
	if e.Snapshot == nil || e.Snapshot.View() == nil {
		return
	}
	cfg := e.Snapshot.View()
	if err := ords.PrepareTimeSeriesOrderTasks(ctx, e.Snapshot.DataDir(), cfg.Name, e.historyAccounts, core.RealEnv(cfg.Env)); err != nil {
		log.Warn("prepare order history tasks fail", zap.Error(err))
	}
}

// openVenues opens the session's venues: the broker sessions of an embedded account owner, the credential-free
// public sessions of a Hub robot.
func (e *LiveEnv) openVenues() error {
	if !e.Hub {
		if _, err := e.Session.ensureVenues(e.Snapshot, core.RunModeLive); err != nil {
			return err
		}
		return nil
	}
	public, err := robotPublicSnapshot(e.Snapshot)
	if err != nil {
		return err
	}
	if err := ensureRobotPublicExchange(e.Session, public); err != nil {
		return err
	}
	e.Public = public
	return nil
}

func (e *LiveEnv) topology() Topology {
	if e.Hub {
		return TopologyHub
	}
	return TopologyEmbedded
}

// decideHub fixes the topology of the run; the first deciding engine (the replay host first) wins.
func (e *LiveEnv) decideHub(hub bool) {
	if !e.hubDecided {
		e.Hub, e.hubDecided = hub, true
	}
}

// addBinding keeps the bindings of the run: their Close joins after the account work.
func (e *LiveEnv) addBinding(binding FactorLiveBinding) {
	if binding.Close != nil {
		e.closers = append(e.closers, binding.Close)
	}
}

// addClient keeps a Hub client of the run: it closes before the session.
func (e *LiveEnv) addClient(client *hub.HubClient) { e.clients = append(e.clients, client) }

// closeSession releases the run: Hub clients first, then the Process (a binding may own transport workers
// still used by it, so every admitted operation joins before those workers close), the bindings and the session.
func (e *LiveEnv) closeSession() error {
	for _, client := range e.clients {
		if client != nil {
			client.Close()
		}
	}
	e.Session.process.Close()
	result := errors.Join(e.Session.process.CloseError())
	for i := len(e.closers) - 1; i >= 0; i-- {
		result = errors.Join(result, e.closers[i]())
	}
	e.Session.close()
	return result
}

// bindRunFault makes a panic of any goroutine started with goroutine.Go on the returned context cancel the run.
// joinFault adds the recorded panic to the run's result, so the orderly shutdown returns it and the process exits
// non-zero.
func bindRunFault(ctx context.Context, cancel context.CancelFunc) (context.Context, func(result error) error) {
	var fault atomic.Pointer[error]
	ctx = goroutine.WithSink(ctx, func(_ string, err error) {
		fault.CompareAndSwap(nil, &err)
		cancel()
	})
	return ctx, func(result error) error {
		if err := fault.Load(); err != nil {
			return errors.Join(result, *err)
		}
		return result
	}
}

// start runs one robot per account and joins their results; the first account to end cancels the others.
func (e *LiveEnv) start(ctx context.Context, cancel context.CancelFunc, engine LiveEngine) (result error) {
	results := make(chan error, len(e.Plan.Accounts))
	e.Session.dashMu.Lock()
	e.Session.dashAccounts = slices.Clone(e.Plan.Accounts)
	e.Session.dashMu.Unlock()
	if !e.Hub {
		// embedded robots hold the credentials and check their accounts: no robot goes past its check before
		// every account of the run passed (a Hub robot checks nothing, the Hub account owner does)
		e.Session.verifyGate = newVerifyGate(len(e.Plan.Accounts))
	}
	for _, account := range e.Plan.Accounts {
		goroutine.Go(ctx, "entry.LiveEnv.start", func() {
			// a panic in the robot (a strategy callback) is its result: the join below must always get one, or the
			// process stays alive with no robot
			var err error
			defer func() {
				results <- err
				cancel()
			}()
			defer goroutine.Capture("entry.LiveEnv.start", &err)
			err = engine.Live(ctx, e, account)
		})
	}
	for range e.Plan.Accounts {
		result = errors.Join(result, <-results)
	}
	return result
}

// runExplicitTradeSpecContext plans the live run of a RunSpec and runs it.
func runExplicitTradeSpecContext(ctx context.Context, opts RunOptions, spec *config.Spec, startup runtimepkg.ShellStartupFunc) *errs.Error {
	if _, planErr := NewRunPlan(spec, CommandTrade); planErr != nil {
		// Only an unset env reaches the generic refusal (normalized configs default to dry_run). Keep the
		// history check first so a cold-history declaration is still reported before the refusal.
		if spec != nil && spec.View() != nil && spec.View().Env == "" {
			if err := validateNoColdHistory(spec); err != nil {
				return errs.New(core.ErrBadConfig, err)
			}
		}
		return errs.NewMsg(core.ErrBadConfig, "%s", planErr.Error())
	}
	if err := runTrade(ctx, opts, spec, startup, liveOptions{Out: os.Stdout}); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	return nil
}

// runLiveEngine runs the live driver with an explicit engine: embedders and tests that bring their own strategies
// (options.Configs) instead of the RunSpec's policies.
func runLiveEngine(ctx context.Context, opts RunOptions, spec *config.Spec, engine Engine, startup runtimepkg.ShellStartupFunc, options liveOptions) error {
	plan, err := engine.Plan(spec, CommandTrade)
	if err != nil {
		return err
	}
	return runSupervised(ctx, &LiveEnv{Options: opts, Spec: spec, Plan: plan, Provider: options.Provider, Out: options.Out, Startup: startup, engine: engine, configs: options.Configs}, runLive)
}
