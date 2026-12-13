package entry

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banexg/errs"
)

// timeSeriesEngine is the per-instrument strategy engine (`engine: time_series`, the default). Alone it runs the
// back-test of opt.BackTest and, live, one execution-backed robot per account; next to a factor engine it is a
// guest of the shared account and clock (ReplayGuest) and its policies are bridged into the factor accounts.
type timeSeriesEngine struct{}

func (timeSeriesEngine) Name() string { return config.EngineTimeSeries }

// tsLiveState is the per-run state of the time-series engine: the account declarations, the provider factories
// and the prepared account bindings of the accounts it owns.
type tsLiveState struct {
	configs   map[string]runner.Config
	factories map[string]FactorLiveBindingFactory
	bindings  map[string]FactorLiveBinding
	clients   map[string]*execution.HubClient
}

// Plan validates the time-series part of a command. Alone, a replay needs readable history and a live run the
// explicit execution declarations; next to a factor engine the history is read through the factor storage and the
// accounts are the factor accounts, so only the policies' accounts are planned.
func (timeSeriesEngine) Plan(spec *config.RunSpec, cmd Command) (EnginePlan, error) {
	plan := EnginePlan{Engine: config.EngineTimeSeries, LogName: "trade"}
	standalone := len(spec.Engines()) <= 1
	switch cmd {
	case CommandBacktest:
		if standalone {
			if err := validateLegacyHistory(spec); err != nil {
				return plan, err
			}
		}
	case CommandTrade:
		u := spec.Config()
		if standalone {
			if err := timeSeriesLiveRoute(u); err != nil {
				return plan, err
			}
		}
		for _, policy := range u.RunPolicy {
			if policy.Engine != config.EngineTimeSeries {
				continue
			}
			accounts, err := u.PolicyAccounts(policy)
			if err != nil {
				return plan, err
			}
			plan.Accounts = append(plan.Accounts, accounts...)
		}
		slices.Sort(plan.Accounts)
		plan.Accounts = slices.Compact(plan.Accounts)
	}
	return plan, nil
}

// timeSeriesLiveRoute is the rule of a time-series-only live run: prod and dry_run with explicit execution
// declarations (the legacy live sender is gone).
func timeSeriesLiveRoute(u *config.UnifiedConfig) error {
	live := u.Root.Env == core.RunEnvProd || u.Root.Env == core.RunEnvDryRun
	switch {
	case live && (len(u.Execution) > 0 || len(u.AccountExecution) > 0):
		return nil
	case live:
		return errors.New("time-series execution: prod/dry_run requires explicit execution ledger, risk, funding and protection declarations; the legacy live sender is disabled")
	default:
		return errors.New(config.UnsupportedLiveEnvMessage(u.Root.Env))
	}
}

// Backtest replays the time-series policies with opt.BackTest.
func (timeSeriesEngine) Backtest(ctx context.Context, env *BacktestEnv) error {
	if env.Mode == string(runner.Weights) {
		return errs.NewMsg(core.ErrBadConfig, "backtest: weights mode requires a factor policy")
	}
	if err := runTimeSeriesBacktest(ctx, env.Args, env.Spec); err != nil {
		return err
	}
	return nil
}

// PrepareLive derives the account declarations of the accounts the engine owns and, alone, fixes the topology.
func (timeSeriesEngine) PrepareLive(env *LiveEnv) error {
	owned := env.Plan
	if part, ok := env.Plan.Part(config.EngineTimeSeries); ok {
		owned = part
	}
	standalone := env.Plan.Engine == config.EngineTimeSeries
	if standalone {
		if err := rejectExecutionDump(env.Args); err != nil {
			return err
		}
	}
	if len(owned.Accounts) == 0 && !standalone {
		return nil
	}
	st := &tsLiveState{bindings: map[string]FactorLiveBinding{}, clients: map[string]*execution.HubClient{}}
	env.SetState(config.EngineTimeSeries, st)
	if !standalone && !env.Hub && env.Spec.Config().Root.Env != core.RunEnvProd {
		// an embedded dry_run has no account owner: BindLive refuses the accounts
		return nil
	}
	configs, err := buildTimeSeriesLiveConfigs(env.Spec)
	if err != nil {
		return err
	}
	st.configs = configs
	accounts := make([]string, 0, len(configs))
	for account := range configs {
		accounts = append(accounts, account)
	}
	slices.Sort(accounts)
	if standalone {
		env.decideHub(timeSeriesUsesHub(env.Spec, accounts))
	}
	if env.Hub {
		if standalone {
			for _, account := range accounts {
				if err := rejectEmbeddedProvider(env.Spec, account, "time-series execution: cannot mix default Hub and embedded execution providers in one robot"); err != nil {
					return err
				}
			}
		}
		return nil
	}
	if env.Spec.Config().Root.Env == core.RunEnvDryRun {
		return errors.New("time-series execution: dry_run requires Hub paper execution; embedded live adapters are forbidden")
	}
	st.factories, err = resolveFactorLiveFactories(env.Spec, owned.Accounts, "")
	return err
}

// BindLive prepares the account: the verified provider binding of an embedded account owner, or the public
// binding registered with the Hub.
func (timeSeriesEngine) BindLive(ctx context.Context, env *LiveEnv, account string) error {
	st := liveState[*tsLiveState](env, config.EngineTimeSeries)
	if st == nil || st.configs == nil {
		return errors.New(unsupportedLiveEnvMessage(env.Snapshot.View().Env))
	}
	c, ok := st.configs[account]
	if !ok {
		return fmt.Errorf("time-series execution: account %s has no explicit strategy binding", account)
	}
	if env.Hub {
		return st.registerHub(ctx, env, account, c)
	}
	venue, _, refused, resolveErr := env.Session.resolveAccount(env.Snapshot.View(), &c)
	if resolveErr != nil {
		return resolveErr
	}
	st.configs[account] = c
	binding, err := st.factories[account](ctx, venue.Exchange, env.Snapshot, c)
	binding.venue, binding.refused = venue, refused
	env.addBinding(binding)
	if err != nil {
		return err
	}
	if _, err := env.Session.prepareMixedLiveBinding(env.Snapshot, c, &binding); err != nil {
		return err
	}
	st.bindings[account] = binding
	return nil
}

// registerHub builds the public binding of a Hub account and registers it with the Hub; a missing Hub is an
// error, never permission for a local sender.
func (st *tsLiveState) registerHub(ctx context.Context, env *LiveEnv, account string, c runner.Config) error {
	if err := rejectEmbeddedProvider(env.Spec, account, "factor: cannot mix Hub and embedded execution providers"); err != nil {
		return err
	}
	// the account's broker is declared by the full configuration; the sessions are the public ones
	venue, venueErr := env.Session.accountVenue(env.Snapshot.View(), account)
	if venueErr != nil {
		return venueErr
	}
	binding, err := robotTSBinding(ctx, venue, env.Session.liveMarkets(), env.Snapshot.View(), env.Public, &c)
	if err != nil {
		return err
	}
	st.configs[account] = c
	if _, err := env.Session.prepareMixedLiveBinding(env.Snapshot, c, &binding); err != nil {
		return err
	}
	client, err := newRobotHubClient(env, account)
	if err != nil {
		return err
	}
	if binding.Account, err = registerRobotHubAccount(ctx, client, env.Snapshot, []runner.Config{c}, binding); err != nil {
		return err
	}
	st.bindings[account], st.clients[account] = binding, client
	return nil
}

// Live runs the account's time-series robot.
func (timeSeriesEngine) Live(ctx context.Context, env *LiveEnv, account string) error {
	st := liveState[*tsLiveState](env, config.EngineTimeSeries)
	if st == nil {
		return errors.New("time-series execution: live run is not prepared")
	}
	c, binding := st.configs[account], st.bindings[account]
	if env.Hub {
		return env.Session.runTimeSeriesHubAccount(ctx, env.Snapshot, c, binding, st.clients[account], env.Startup)
	}
	return env.Session.runTimeSeriesExecutionAccount(ctx, env.Snapshot, c, binding, env.Startup)
}

// joinReplay attaches the time-series policies to a shared replay: one runtime per account, fed by the host's
// historical batches and trading through the shared order manager of the account.
func (timeSeriesEngine) joinReplay(rp *sharedReplay) error {
	// TS-only accounts borrow the same process account core, without creating a
	// factor Session or synthetic strategy job for those accounts.
	if err := rp.openTSOnlyAccounts(); err != nil {
		return err
	}
	rp.accountNames = make([]string, 0, len(rp.accounts))
	for account := range rp.accounts {
		rp.accountNames = append(rp.accountNames, account)
	}
	slices.Sort(rp.accountNames)
	for _, account := range rp.accountNames {
		consumer, err := rp.assembleAccount(account)
		if err != nil {
			return err
		}
		if consumer != nil {
			rp.consumers = append(rp.consumers, *consumer)
		}
	}
	return nil
}
