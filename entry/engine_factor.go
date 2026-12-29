package entry

import (
	"context"
	"errors"
	"fmt"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banexg/errs"
)

// factorEngine is the portfolio engine (`engine: factor`): factor strategies decide target weights on a
// DecisionInterval, the shared execution account trades them. It owns the replay clock of mixed runs.
type factorEngine struct{}

func (factorEngine) Name() string { return config.EngineFactor }

func (factorEngine) replayHost() {}

// factorLiveState is the per-run state of the factor engine: the validated run plan, the provider factories and
// the prepared account bindings.
type factorLiveState struct {
	plan      *factorLiveRunPlan
	factories map[string]FactorLiveBindingFactory
	writer    *factorLiveWriter
	bindings  map[string]FactorLiveBinding
	clients   map[string]*hub.HubClient
}

// Plan validates the factor part of a command without touching any resource. A backtest plan carries the
// resolved strategy configs; a trade plan the accounts the factor policies trade on.
func (factorEngine) Plan(spec *config.Spec, cmd Command) (EnginePlan, error) {
	plan := EnginePlan{Engine: config.EngineFactor, LogName: "factor"}
	switch cmd {
	case CommandBacktest:
		configs, err := validatedFactorBacktestConfigs(spec)
		if err != nil {
			return plan, err
		}
		plan.data = configs
	case CommandTrade:
		u := spec.View()
		for _, policy := range u.Policies {
			if policy.Engine != config.EngineFactor {
				continue
			}
			accounts, err := u.PolicyAccounts(policy)
			if err != nil {
				return plan, err
			}
			for _, account := range accounts {
				if !containsString(plan.Accounts, account) {
					plan.Accounts = append(plan.Accounts, account)
				}
			}
		}
	}
	return plan, nil
}

func containsString(list []string, value string) bool {
	for _, item := range list {
		if item == value {
			return true
		}
	}
	return false
}

// Backtest replays the factor strategies: alone through the paper sinks (or a custom account sink factory), or
// with the time-series guests of a Composite on one shared account and clock.
func (factorEngine) Backtest(ctx context.Context, env *BacktestEnv) error {
	if env.Options.Separate {
		return errs.New(core.ErrBadConfig, errSeparateTimeSeriesOnly)
	}
	configs, _ := env.Plan.Part(config.EngineFactor)
	replay, _ := configs.data.([]runner.Config)
	if env.Factory != nil {
		if replay == nil {
			var err error
			if replay, err = validatedFactorBacktestConfigs(env.Spec); err != nil {
				return errs.New(core.ErrBadConfig, err)
			}
		}
		return runFactorReplayCommand(ctx, env.Options, env.Spec, replay, env.Factory, env.Out)
	}
	if err := unifiedFactorBacktestOutputContext(ctx, env, replay); err != nil {
		return err
	}
	return nil
}

// PrepareLive derives and validates the factor strategies of a live run and fixes its topology.
func (factorEngine) PrepareLive(env *LiveEnv) error {
	configs := env.configs
	if configs == nil {
		built, err := buildFactorConfigs(env.Spec, runner.Trade)
		if err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
		configs = built
	}
	plan, err := planFactorLiveRun(env.Options, env.Spec, configs, env.Provider)
	if err != nil {
		return err
	}
	env.decideHub(plan.hub)
	env.claimAccounts(config.EngineFactor, plan.accounts)
	st := &factorLiveState{plan: plan, bindings: map[string]FactorLiveBinding{}, clients: map[string]*hub.HubClient{}, writer: &factorLiveWriter{Writer: env.Out}}
	if !plan.hub {
		if st.factories, err = resolveFactorLiveFactories(env.Spec, plan.accounts, env.Provider); err != nil {
			return err
		}
	}
	env.SetState(config.EngineFactor, st)
	return nil
}

// BindLive prepares the account: the verified provider binding of an embedded account owner, or the public
// binding registered with the Hub.
func (factorEngine) BindLive(ctx context.Context, env *LiveEnv, account string) error {
	st := liveState[*factorLiveState](env, config.EngineFactor)
	if st == nil || st.plan.groups[account] == nil {
		return fmt.Errorf("factor: account %s has no live strategy", account)
	}
	merged := st.plan.merged[account]
	venue, venueErr := env.Session.accountVenue(env.Snapshot.View(), account)
	if venueErr != nil {
		return venueErr
	}
	if env.Hub {
		return st.registerHub(ctx, env, account, merged, venue)
	}
	factory := st.factories[account]
	if factory == nil {
		return fmt.Errorf("account %s: live provider is not configured", account)
	}
	// the session of the account's own broker
	binding, err := factory(ctx, venue.Exchange, env.Snapshot, merged)
	binding.venue = venue
	env.addBinding(binding)
	if err != nil {
		return err
	}
	if _, err := env.Session.prepareMixedLiveBinding(env.Snapshot, merged, &binding); err != nil {
		return err
	}
	st.bindings[account] = binding
	env.noteOrderHistory(account, binding)
	return nil
}

// registerHub builds the public binding of a Hub account and registers it with the Hub.
func (st *factorLiveState) registerHub(ctx context.Context, env *LiveEnv, account string, c runner.Config, venue *accountVenue) error {
	if err := rejectEmbeddedProvider(env.Spec, account, "factor: cannot mix Hub and embedded execution providers"); err != nil {
		return err
	}
	client, err := newRobotHubClient(env, account)
	if err != nil {
		return err
	}
	binding, err := robotPublicBinding(ctx, venue, env.Session.liveMarkets(), env.Public, &c, client.MoneyScales)
	if err != nil {
		return err
	}
	st.plan.merged[account] = c
	if _, err := env.Session.prepareMixedLiveBinding(env.Snapshot, c, &binding); err != nil {
		return err
	}
	if binding.Account, err = keepRobotHubAccount(ctx, client, env.Snapshot, st.plan.groups[account], binding); err != nil {
		return err
	}
	st.bindings[account], st.clients[account] = binding, client
	env.noteOrderHistory(account, binding)
	return nil
}

// Live runs the account's factor robot.
func (factorEngine) Live(ctx context.Context, env *LiveEnv, account string) error {
	st := liveState[*factorLiveState](env, config.EngineFactor)
	if st == nil {
		return errors.New("factor: live run is not prepared")
	}
	group, binding := st.plan.groups[account], st.bindings[account]
	if env.Hub {
		return env.Session.runFactorHubAccount(ctx, env.Snapshot, group, binding, st.clients[account], st.writer, env.Startup, st.plan.sourceOptions)
	}
	return env.Session.runFactorsLiveWithStartup(ctx, env.Snapshot, group, binding, st.writer, env.Startup, st.plan.sourceOptions)
}

// rejectEmbeddedProvider refuses an account whose execution.live_provider is an embedded one in a Hub run.
func rejectEmbeddedProvider(spec *config.Spec, account, message string) error {
	provider, _ := accountExecutionFields(spec.View(), account)["live_provider"].(string)
	if provider != "" && provider != "banexg" && provider != "hub" {
		return errors.New(message)
	}
	return nil
}

// newRobotHubClient opens the Hub socket client of the account; the run closes it.
func newRobotHubClient(env *LiveEnv, account string) (*hub.HubClient, error) {
	socket := env.hostedSocket
	if socket == "" {
		var err error
		if socket, err = robotHubSocket(env.Spec, account, env.Snapshot.DataDir()); err != nil {
			return nil, err
		}
	}
	client := hub.NewHubClient(socket)
	env.addClient(client)
	return client, nil
}
