package entry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/live"
	"github.com/banbox/banexg/errs"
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
func runTrade(ctx context.Context, args *config.CmdArgs, spec *config.RunSpec, startup live.ShellStartupFunc, options liveOptions) error {
	if args == nil {
		args = &config.CmdArgs{}
	}
	engine, err := engineForSpec(spec)
	if err != nil {
		return err
	}
	plan, err := engine.Plan(spec, CommandTrade)
	if err != nil {
		return err
	}
	return runLive(ctx, &LiveEnv{Args: args, Spec: spec, Plan: plan, Provider: options.Provider, Out: options.Out, Startup: startup, engine: engine, configs: options.Configs})
}

func runLive(ctx context.Context, env *LiveEnv) (result error) {
	engine, ok := env.engine.(LiveEngine)
	if !ok {
		return fmt.Errorf("engine %s does not support live trading", env.engine.Name())
	}
	if err := engine.PrepareLive(env); err != nil {
		return err
	}
	var commands []string
	if env.Plan.LogName != "" {
		commands = append(commands, env.Plan.LogName)
	}
	session, snapshot, openErr := openExplicitEntrySessionFromSpecContext(ctx, env.Args, env.Spec, commands...)
	if openErr != nil {
		return openErr
	}
	env.Session, env.Snapshot = session, snapshot
	defer func() { result = errors.Join(result, env.closeSession()) }()
	if err := env.openVenues(); err != nil {
		return err
	}
	if profileErr := session.liveLauncher(env.topology()).StartProfiles(); profileErr != nil {
		return profileErr
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// every account is bound before any robot starts: no account trades while another binding can still fail
	for _, account := range env.Plan.Accounts {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := engine.BindLive(ctx, env, account); err != nil {
			return err
		}
	}
	return env.start(ctx, cancel, engine)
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
func (e *LiveEnv) addClient(client *execution.HubClient) { e.clients = append(e.clients, client) }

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

// start runs one robot per account and joins their results; the first account to end cancels the others.
func (e *LiveEnv) start(ctx context.Context, cancel context.CancelFunc, engine LiveEngine) (result error) {
	results := make(chan error, len(e.Plan.Accounts))
	for _, account := range e.Plan.Accounts {
		go func() {
			results <- engine.Live(ctx, e, account)
			cancel()
		}()
	}
	for range e.Plan.Accounts {
		result = errors.Join(result, <-results)
	}
	return result
}

// runExplicitTradeSpecContext plans the live run of a RunSpec and runs it.
func runExplicitTradeSpecContext(ctx context.Context, args *config.CmdArgs, spec *config.RunSpec, startup live.ShellStartupFunc) *errs.Error {
	if _, planErr := NewRunPlan(spec, CommandTrade); planErr != nil {
		// Only an unset env reaches the generic refusal (normalized configs default to dry_run). Keep the
		// history check first so a cold-history declaration is still reported before the refusal.
		if spec != nil && spec.Config() != nil && spec.Config().Root.Env == "" {
			if err := validateLegacyHistory(spec); err != nil {
				return errs.New(core.ErrBadConfig, err)
			}
		}
		return errs.NewMsg(core.ErrBadConfig, "%s", planErr.Error())
	}
	if err := runTrade(ctx, args, spec, startup, liveOptions{Out: os.Stdout}); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	return nil
}

// runLiveEngine runs the live driver with an explicit engine: embedders and tests that bring their own strategies
// (options.Configs) instead of the RunSpec's policies.
func runLiveEngine(ctx context.Context, args *config.CmdArgs, spec *config.RunSpec, engine Engine, startup live.ShellStartupFunc, options liveOptions) error {
	if args == nil {
		args = &config.CmdArgs{}
	}
	plan, err := engine.Plan(spec, CommandTrade)
	if err != nil {
		return err
	}
	return runLive(ctx, &LiveEnv{Args: args, Spec: spec, Plan: plan, Provider: options.Provider, Out: options.Out, Startup: startup, engine: engine, configs: options.Configs})
}
