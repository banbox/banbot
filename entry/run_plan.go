package entry

import (
	"errors"
	"fmt"
	"slices"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// Command is the entry command a run plan is derived for.
type Command string

const (
	CommandBacktest Command = "backtest"
	CommandOptimize Command = "optimize"
	CommandTrade    Command = "trade"
	CommandData     Command = "data"
	CommandStorage  Command = "storage"
)

// Profile selects how a runtime is composed and which stages a launch runs. Live and the back-test family are
// profiles of the same launcher.
type Profile string

const (
	// ProfileBacktest replays history from TimeRange.StartMS with the venue sessions of the configuration.
	ProfileBacktest Profile = "backtest"
	// ProfileTrial is a back-test owned by an optimiser trial: same composition, but profiled by the optimiser.
	ProfileTrial Profile = "trial"
	// ProfileLive drives execution-backed robots in real time.
	ProfileLive Profile = "live"
	// ProfileData serves tools and downloads: venue sessions, wall-clock start.
	ProfileData Profile = "data"
	// ProfileStorage is venue-free: storage, catalog and configuration only.
	ProfileStorage Profile = "storage"
)

// RunMode is the core run mode of the profile's runtimes.
func (p Profile) RunMode() string {
	switch p {
	case ProfileBacktest, ProfileTrial:
		return core.RunModeBackTest
	case ProfileLive:
		return core.RunModeLive
	default:
		return core.RunModeData
	}
}

// UsesVenues reports whether the runtime shares the session's venue sessions.
func (p Profile) UsesVenues() bool { return p != ProfileStorage }

// AnchorsAtRange reports whether the runtime clock starts at the configured time range (replay profiles); the
// others start at the wall clock.
func (p Profile) AnchorsAtRange() bool { return p == ProfileBacktest || p == ProfileTrial }

// startMS is the clock start of the profile for a configuration.
func (p Profile) startMS(cfg *config.Config) int64 {
	if !p.AnchorsAtRange() {
		return btime.UTCStamp()
	}
	if cfg != nil && cfg.TimeRange != nil {
		return cfg.TimeRange.StartMS
	}
	return 0
}

// Topology is how a live robot reaches its account: through the Hub (credential-free robot) or with an embedded
// account owner holding the credentials.
type Topology string

const (
	TopologyNone     Topology = ""
	TopologyEmbedded Topology = "embedded"
	TopologyHub      Topology = "hub"
)

// Services are the optional launch services of a plan.
type Services struct {
	// Profiles starts the CPU/memory profilers of the session.
	Profiles bool
	// Notifier attaches rpc notifications to the runtime logger and announces start/stop.
	Notifier bool
	// Crons starts the maintenance jobs of the runtime scheduler.
	Crons bool
	// Dashboard starts the account dashboard API and script host (the entry owns the web server).
	Dashboard bool
	// VerifyAccounts runs the startup account checks. Embedded robots hold the credentials and fail closed;
	// Hub robots hold none (the Hub account owner verifies its accounts), so they skip the stage by design.
	VerifyAccounts bool
}

// RunPlan is the pure description of one run, derived from a RunSpec and a command: which engines, in which mode
// and topology, for which accounts and venues, with which services. It owns no resource.
type RunPlan struct {
	Command Command
	Profile Profile
	Env     string
	Engines []string
	// Engine names the strategy engine of a trade plan ("a+b" for a Composite); empty for the other commands.
	Engine   string
	Topology Topology
	Accounts []string
	Venues   []string
	Services Services
}

// PlanError is the typed refusal of a run plan.
type PlanError struct{ Msg string }

func (e *PlanError) Error() string { return e.Msg }

// NewRunPlan derives the plan of a command from a RunSpec. It applies the run-plan rules shared with the Web
// preflight (config.ValidateLiveEnv and config.ValidateLiveTopology) and never touches storage or venues.
func NewRunPlan(spec *config.Spec, command Command) (RunPlan, error) {
	if spec == nil || spec.View() == nil {
		return RunPlan{}, &PlanError{"run plan requires a RunSpec"}
	}
	u := spec.View()
	plan := RunPlan{Command: command, Env: u.Env, Engines: spec.Engines()}
	switch command {
	case CommandBacktest:
		plan.Profile, plan.Services = ProfileBacktest, Services{Profiles: true}
	case CommandOptimize:
		plan.Profile, plan.Services = ProfileTrial, Services{Profiles: true}
	case CommandData:
		plan.Profile, plan.Services = ProfileData, Services{Profiles: true}
	case CommandStorage:
		plan.Profile = ProfileStorage
	case CommandTrade:
		return planTrade(spec, plan)
	default:
		return RunPlan{}, &PlanError{fmt.Sprintf("unknown command %q", command)}
	}
	return plan, nil
}

func planTrade(spec *config.Spec, plan RunPlan) (RunPlan, error) {
	u := spec.View()
	plan.Profile = ProfileLive
	if err := config.ValidateLiveEnv(u.Env); err != nil {
		return RunPlan{}, err
	}
	if issues := u.TestnetIssues(); len(issues) > 0 {
		// env: test never falls back to production hosts: a trading venue without a test environment refuses the run
		return RunPlan{}, &config.IssueList{Issues: issues}
	}
	engine, err := engineForSpec(spec)
	if err != nil {
		return RunPlan{}, err
	}
	enginePlan, err := engine.Plan(spec, CommandTrade)
	if err != nil {
		return RunPlan{}, err
	}
	plan.Engine = enginePlan.Engine
	accounts, err := planAccounts(u)
	if err != nil {
		return RunPlan{}, err
	}
	plan.Accounts = accounts
	plan.Venues = planVenues(u, accounts)
	hub, err := liveProviderTopology(u, accounts, "")
	if err != nil {
		return RunPlan{}, err
	}
	if err := config.ValidateLiveTopology(u.Env, hub); err != nil {
		return RunPlan{}, err
	}
	plan.Topology = TopologyEmbedded
	if hub {
		plan.Topology = TopologyHub
	}
	plan.Services = Services{Profiles: true, Notifier: true, Crons: true, Dashboard: true, VerifyAccounts: !hub}
	return plan, nil
}

// planAccounts lists, sorted, the accounts the run policies trade on.
func planAccounts(u *config.Config) ([]string, error) {
	var accounts []string
	for _, policy := range u.Policies {
		names, err := u.PolicyAccounts(policy)
		if err != nil {
			return nil, err
		}
		if policy.Account == "" && !core.RealEnv(u.Env) {
			// outside prod an account-less policy trades on one account; name `account:` to paper-trade on several
			if tradable := tradableAccountNames(u); len(tradable) > 1 {
				log.Warn("policy without account trades only on one account outside prod; set run_policy[].account to run on the others",
					zap.String("env", u.Env), zap.Strings("account", names), zap.Strings("tradable", tradable))
			}
		}
		accounts = append(accounts, names...)
	}
	slices.Sort(accounts)
	return slices.Compact(accounts), nil
}

func tradableAccountNames(u *config.Config) []string {
	var names []string
	for name, account := range u.Accounts {
		if account != nil && !account.NoTrade {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	return names
}

// planVenues lists, sorted, the broker venues the plan's accounts declare.
func planVenues(u *config.Config, accounts []string) []string {
	var venues []string
	for _, name := range accounts {
		if account := u.Accounts[name]; account != nil && account.Venue != "" {
			venues = append(venues, account.Venue)
		}
	}
	slices.Sort(venues)
	return slices.Compact(venues)
}

// liveProviderTopology reports whether the accounts trade through the Hub. name is an explicit provider
// ("" = each account's execution.live_provider). Hub and embedded providers cannot mix in one robot.
func liveProviderTopology(u *config.Config, accounts []string, name string) (bool, error) {
	if name != "" {
		return name == "banexg" || name == "hub", nil
	}
	hub, embedded := false, false
	for _, account := range accounts {
		provider, _ := accountExecutionFields(u, account)["live_provider"].(string)
		if provider == "" || provider == "banexg" || provider == "hub" {
			hub = true
		} else {
			embedded = true
		}
	}
	if hub && embedded {
		return false, errors.New("factor: cannot mix default Hub and embedded execution providers in one robot")
	}
	return hub, nil
}
