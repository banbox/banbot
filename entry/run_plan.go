package entry

import (
	"errors"
	"fmt"
	"slices"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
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

// Route is the live engine path a trade plan takes.
type Route string

const (
	RouteNone       Route = ""
	RouteFactor     Route = "factor"
	RouteTimeSeries Route = "time-series"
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
	Command  Command
	Profile  Profile
	Env      string
	Engines  []string
	Route    Route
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
func NewRunPlan(spec *config.RunSpec, command Command) (RunPlan, error) {
	if spec == nil || spec.Config() == nil {
		return RunPlan{}, &PlanError{"run plan requires a RunSpec"}
	}
	u := spec.Config()
	plan := RunPlan{Command: command, Env: u.Root.Env, Engines: spec.Engines()}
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

func planTrade(spec *config.RunSpec, plan RunPlan) (RunPlan, error) {
	u := spec.Config()
	plan.Profile = ProfileLive
	if err := config.ValidateLiveEnv(u.Root.Env); err != nil {
		return RunPlan{}, err
	}
	switch {
	case slices.Contains(plan.Engines, config.EngineFactor):
		plan.Route = RouteFactor
	case (u.Root.Env == core.RunEnvProd || u.Root.Env == core.RunEnvDryRun) && (len(u.Execution) > 0 || len(u.AccountExecution) > 0):
		plan.Route = RouteTimeSeries
	case u.Root.Env == core.RunEnvProd || u.Root.Env == core.RunEnvDryRun:
		return RunPlan{}, errors.New("time-series execution: prod/dry_run requires explicit execution ledger, risk, funding and protection declarations; the legacy live sender is disabled")
	default:
		return RunPlan{}, errors.New(config.UnsupportedLiveEnvMessage(u.Root.Env))
	}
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
	if err := config.ValidateLiveTopology(u.Root.Env, hub); err != nil {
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
func planAccounts(u *config.UnifiedConfig) ([]string, error) {
	var accounts []string
	for _, policy := range u.RunPolicy {
		names, err := u.PolicyAccounts(policy)
		if err != nil {
			return nil, err
		}
		accounts = append(accounts, names...)
	}
	slices.Sort(accounts)
	return slices.Compact(accounts), nil
}

// planVenues lists, sorted, the broker venues the plan's accounts declare.
func planVenues(u *config.UnifiedConfig, accounts []string) []string {
	var venues []string
	for _, name := range accounts {
		if account := u.Root.Accounts[name]; account != nil && account.Venue != "" {
			venues = append(venues, account.Venue)
		}
	}
	slices.Sort(venues)
	return slices.Compact(venues)
}

// liveProviderTopology reports whether the accounts trade through the Hub. name is an explicit provider
// ("" = each account's execution.live_provider). Hub and embedded providers cannot mix in one robot.
func liveProviderTopology(u *config.UnifiedConfig, accounts []string, name string) (bool, error) {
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
