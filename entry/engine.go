package entry

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/internal/botlease"
	"github.com/banbox/banbot/internal/registry"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/errs"
)

// Engine is one strategy engine of a run: a way to replay history and to trade live accounts from the
// run_policy entries that name it (`engine: <Name>`). The launch machinery (RunPlan, Launcher, the live drivers)
// is engine-agnostic: a new engine (statistical arbitrage, options, ...) only has to be registered with
// RegisterEngine.
//
// Plan is the resource-free validation of the engine's part of a command (it creates no session, runtime or
// connection); Backtest replays history; Live runs one account's robot after the driver prepared it (a live
// engine also implements LiveEngine).
type Engine interface {
	Name() string
	Plan(spec *config.Spec, cmd Command) (EnginePlan, error)
	Backtest(ctx context.Context, env *BacktestEnv) error
	Live(ctx context.Context, env *LiveEnv, account string) error
}

// LiveEngine is the account preparation an engine adds to Live: PrepareLive derives the engine's account
// declarations before any resource exists, BindLive builds the account's binding (embedded: the verified provider
// binding; Hub: the registration with the Hub) after the live driver opened the session.
type LiveEngine interface {
	Engine
	PrepareLive(env *LiveEnv) error
	BindLive(ctx context.Context, env *LiveEnv, account string) error
}

// EnginePlan is what an engine's Plan decided for a command. Parts is set for a Composite; data is the engine's
// private plan, read back with its own Backtest/Live.
type EnginePlan struct {
	Engine string
	// Accounts are the accounts the engine trades on in a live run, sorted.
	Accounts []string
	// LogName names the run log file of the command (`<name>-<LogName>-<pid>.log`).
	LogName string
	Parts   []EnginePlan
	data    any
}

// Part returns the plan of the named part engine, or the plan itself when it is that engine.
func (p EnginePlan) Part(name string) (EnginePlan, bool) {
	if p.Engine == name {
		return p, true
	}
	for _, part := range p.Parts {
		if found, ok := part.Part(name); ok {
			return found, true
		}
	}
	return EnginePlan{}, false
}

// BacktestEnv is the input of Engine.Backtest.
type BacktestEnv struct {
	Options RunOptions
	Spec    *config.Spec
	Plan    EnginePlan
	// Out receives the engine's result stream (factor decision events and results); nil = none.
	Out io.Writer
	// Factory replaces the paper account owner of a factor replay (embedders); nil = the paper sinks.
	Factory FactorSinkFactory
	// Mode is the CLI execution.mode override ("" = none).
	Mode string
	// Command names the command in the run directory manifest ("" = CommandBacktest).
	Command string
	// guests are the engines replaying on the shared account and clock of this engine (set by Composite).
	guests []ReplayGuest
}

// LiveEnv is the shared state of one live run: the plan, the session the driver opened and the per-account
// bindings the engines prepare. Engines keep their own per-run state with SetState/liveState.
type LiveEnv struct {
	Options RunOptions
	Spec    *config.Spec
	Plan    EnginePlan
	// Provider is the CLI --live-provider override ("" = the configured providers).
	Provider string
	// Out receives factor decision events.
	Out     io.Writer
	Startup runtimepkg.ShellStartupFunc
	Hub     bool

	Session  *explicitEntrySession
	Snapshot *config.Spec
	// Public is the credential-free snapshot of a Hub robot.
	Public *config.Spec

	engine   Engine
	hubSeams *inProcessHubSeams
	// hostedSocket is the private socket of the Hub this run hosts in-process ("" = the configured hub_socket).
	hostedSocket string
	openRobot    func(ctx context.Context, spec *config.Spec) (*explicitEntrySession, *config.Spec, *errs.Error)
	configs      []runner.Config
	hubDecided   bool
	closers      []func() error
	clients      []*hub.HubClient
	state        map[string]any
	// lease is the placement lease of the run; nil is botlease.Process() (tests set it).
	lease *botlease.Guard
	// historyAccounts are the accounts whose robots keep a history in the order database.
	historyAccounts []string
}

// SetState stores the engine's private per-run state.
func (e *LiveEnv) SetState(engine string, value any) {
	if e.state == nil {
		e.state = map[string]any{}
	}
	e.state[engine] = value
}

// liveState returns the engine's private per-run state of type T (nil when unset).
func liveState[T any](e *LiveEnv, engine string) T {
	value, _ := e.state[engine].(T)
	return value
}

// claimAccounts fixes the accounts an engine trades on once its live strategies are validated; they replace the
// policy-derived accounts of the plan (later parts lose the accounts an earlier part claims).
func (e *LiveEnv) claimAccounts(engine string, accounts []string) {
	if e.Plan.Engine == engine {
		e.Plan.Accounts = slices.Clone(accounts)
		return
	}
	var union []string
	for i := range e.Plan.Parts {
		part := &e.Plan.Parts[i]
		if part.Engine == engine {
			part.Accounts = slices.Clone(accounts)
		}
		var owned []string
		for _, account := range part.Accounts {
			if !slices.Contains(union, account) {
				owned = append(owned, account)
			}
		}
		part.Accounts = owned
		union = append(union, owned...)
	}
	e.Plan.Accounts = union
}

var engineRegistry = registry.New[string, Engine]("engines")

func init() {
	engineRegistry.MustRegister(config.EngineFactor, factorEngine{})
	engineRegistry.MustRegister(config.EngineTimeSeries, timeSeriesEngine{})
}

// RegisterEngine installs a strategy engine under the `engine:` name of run_policy entries and makes the
// configuration accept that name (config.RegisterEngineName). A name can be registered once. The registry is the
// extension point of a binary built from this module (entry is not part of the stable strategy import set).
func RegisterEngine(name string, engine Engine) error {
	if name == "" || engine == nil {
		return errors.New("engine: name and implementation required")
	}
	if engine.Name() != name {
		return fmt.Errorf("engine: %q registered as %q", engine.Name(), name)
	}
	if err := config.RegisterEngineName(name); err != nil {
		return err
	}
	if err := engineRegistry.Register(name, engine); err != nil {
		_ = config.UnregisterEngineName(name)
		return err
	}
	return nil
}

// LookupEngine returns the registered engine.
func LookupEngine(name string) (Engine, bool) { return engineRegistry.Lookup(name) }

// engineForSpec is the engine of a RunSpec; a spec without run_policy entries runs the default time-series engine.
func engineForSpec(spec *config.Spec) (Engine, error) {
	names := spec.Engines()
	if len(names) == 0 {
		names = []string{config.EngineTimeSeries}
	}
	return engineFor(names)
}

// runBacktestEngines plans and replays the RunSpec with its engine.
func runBacktestEngines(ctx context.Context, env *BacktestEnv) error {
	if err := ctx.Err(); err != nil {
		return errs.New(core.ErrRunTime, err)
	}
	if err := env.Spec.View().ValidateAdviceEngines(); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	engine, err := engineForSpec(env.Spec)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	if env.Plan, err = engine.Plan(env.Spec, CommandBacktest); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	return engine.Backtest(ctx, env)
}

// engineFor returns the engine of a run: the registered engine of the single engine name, a Composite of the
// parts when several engines share the run.
func engineFor(names []string) (Engine, error) { return engineIn(engineRegistry, names) }

func engineIn(reg *registry.Registry[string, Engine], names []string) (Engine, error) {
	if len(names) == 0 {
		return nil, errors.New("run_policy contains no strategy engine")
	}
	parts := make([]Engine, 0, len(names))
	for _, name := range names {
		engine, ok := reg.Lookup(name)
		if !ok {
			return nil, fmt.Errorf("unknown strategy engine %q", name)
		}
		parts = append(parts, engine)
	}
	if len(parts) == 1 {
		return parts[0], nil
	}
	return NewComposite(parts...), nil
}

// Composite runs several engines over one shared account and one event clock. A replay is hosted by the engine
// owning the historical clock (ReplayHost) with the other engines attached as guests; in a live run every account
// belongs to the first part that trades on it, and the other parts' policies on that account are bridged into it.
type Composite struct{ parts []Engine }

// NewComposite orders the parts: engines owning the replay clock first, the rest in the given order.
func NewComposite(parts ...Engine) *Composite {
	ordered := slices.Clone(parts)
	slices.SortStableFunc(ordered, func(a, b Engine) int {
		_, hostA := a.(ReplayHost)
		_, hostB := b.(ReplayHost)
		switch {
		case hostA == hostB:
			return 0
		case hostA:
			return -1
		}
		return 1
	})
	return &Composite{parts: ordered}
}

// Name joins the part names.
func (c *Composite) Name() string {
	names := make([]string, len(c.parts))
	for i, part := range c.parts {
		names[i] = part.Name()
	}
	return strings.Join(names, "+")
}

// Parts are the engines of the composite, host first.
func (c *Composite) Parts() []Engine { return slices.Clone(c.parts) }

// Plan plans every part; the accounts are the union, each owned by the first part trading on it.
func (c *Composite) Plan(spec *config.Spec, cmd Command) (EnginePlan, error) {
	plan := EnginePlan{Engine: c.Name()}
	for _, part := range c.parts {
		partPlan, err := part.Plan(spec, cmd)
		if err != nil {
			return EnginePlan{}, err
		}
		// an account belongs to the first part trading on it; later parts are bridged into it
		var owned []string
		for _, account := range partPlan.Accounts {
			if !slices.Contains(plan.Accounts, account) {
				owned = append(owned, account)
			}
		}
		partPlan.Accounts = owned
		plan.Parts = append(plan.Parts, partPlan)
		plan.Accounts = append(plan.Accounts, owned...)
		if plan.LogName == "" {
			plan.LogName = partPlan.LogName
		}
	}
	return plan, nil
}

// Backtest replays the host engine with the remaining parts attached as guests of its shared account and clock.
func (c *Composite) Backtest(ctx context.Context, env *BacktestEnv) error {
	var host ReplayHost
	var guests []ReplayGuest
	for _, part := range c.parts {
		switch p := part.(type) {
		case ReplayHost:
			if host == nil {
				host = p
				continue
			}
		}
		guest, ok := part.(ReplayGuest)
		if !ok {
			return errs.NewMsg(errs.CodeNotSupport, "engine %s cannot replay alongside another engine", part.Name())
		}
		guests = append(guests, guest)
	}
	if host == nil {
		return errs.NewMsg(errs.CodeNotSupport, "engines %s have no replay host", c.Name())
	}
	if env.Options.Separate {
		return errs.New(core.ErrBadConfig, errSeparateTimeSeriesOnly)
	}
	if env.Factory != nil {
		return errs.New(core.ErrBadConfig, errors.New("backtest: a custom factor sink cannot replace the mixed engine account owner"))
	}
	shared := *env
	shared.guests = guests
	return host.Backtest(ctx, &shared)
}

// owner is the part of the composite that trades the account.
func (c *Composite) owner(env *LiveEnv, account string) (LiveEngine, error) {
	for i, part := range c.parts {
		if i < len(env.Plan.Parts) && slices.Contains(env.Plan.Parts[i].Accounts, account) {
			if live, ok := part.(LiveEngine); ok {
				return live, nil
			}
			return nil, fmt.Errorf("engine %s does not support live trading", part.Name())
		}
	}
	return nil, fmt.Errorf("account %s belongs to no engine of %s", account, c.Name())
}

// PrepareLive prepares every part.
func (c *Composite) PrepareLive(env *LiveEnv) error {
	for _, part := range c.parts {
		live, ok := part.(LiveEngine)
		if !ok {
			return fmt.Errorf("engine %s does not support live trading", part.Name())
		}
		if err := live.PrepareLive(env); err != nil {
			return err
		}
	}
	return nil
}

// BindLive binds the account with its owner engine.
func (c *Composite) BindLive(ctx context.Context, env *LiveEnv, account string) error {
	owner, err := c.owner(env, account)
	if err != nil {
		return err
	}
	return owner.BindLive(ctx, env, account)
}

// Live runs the account's robot with its owner engine.
func (c *Composite) Live(ctx context.Context, env *LiveEnv, account string) error {
	owner, err := c.owner(env, account)
	if err != nil {
		return err
	}
	return owner.Live(ctx, env, account)
}

// ReplayHost is an engine that owns the historical event clock of a replay; guests attach to it and share its
// account owners, so one SharedAccount sees every engine's orders.
type ReplayHost interface {
	Engine
	replayHost()
}

// ReplayGuest is an engine replaying on the shared account and clock of a ReplayHost: it contributes the
// consumers fed by the host's batches.
type ReplayGuest interface {
	Engine
	joinReplay(rp *sharedReplay) error
}

var errSeparateTimeSeriesOnly = errors.New("backtest: --separate is only supported for time-series policies; use separate configurations for factor tasks")
