package entry

import (
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

// launchOpenStages is the order Launcher.Open runs its stages in.
var launchOpenStages = []Stage{StageCompose, StageAttach, StageVerify, StageSync, StagePrepare, StageBind, StageStart}

func planSpec(t *testing.T, body string) *config.Spec {
	t.Helper()
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}, false)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func TestRunPlanPerCommandAndProfile(t *testing.T) {
	spec := planSpec(t, timeSeriesExecutionYAML())
	for _, tc := range []struct {
		command  Command
		profile  Profile
		mode     string
		venues   bool
		anchored bool
		services Services
	}{
		{CommandBacktest, ProfileBacktest, core.RunModeBackTest, true, true, Services{Profiles: true}},
		{CommandOptimize, ProfileTrial, core.RunModeBackTest, true, true, Services{Profiles: true}},
		{CommandData, ProfileData, core.RunModeData, true, false, Services{Profiles: true}},
		{CommandStorage, ProfileStorage, core.RunModeData, false, false, Services{}},
	} {
		plan, err := NewRunPlan(spec, tc.command)
		if err != nil {
			t.Fatalf("%s: %v", tc.command, err)
		}
		if plan.Profile != tc.profile || plan.Profile.RunMode() != tc.mode || plan.Profile.UsesVenues() != tc.venues || plan.Profile.AnchorsAtRange() != tc.anchored || plan.Services != tc.services {
			t.Errorf("%s: plan = %+v", tc.command, plan)
		}
		if plan.Engine != "" || plan.Topology != TopologyNone {
			t.Errorf("%s: only trade carries a route and topology, got %+v", tc.command, plan)
		}
	}
	if _, err := NewRunPlan(spec, "bogus"); err == nil {
		t.Error("an unknown command must be refused")
	}
	if _, err := NewRunPlan(nil, CommandBacktest); err == nil {
		t.Error("a plan without a RunSpec must be refused")
	}
}

func TestRunPlanTrade(t *testing.T) {
	prod := timeSeriesExecutionYAML()
	hubSpec := planSpec(t, prod)
	plan, err := NewRunPlan(hubSpec, CommandTrade)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Profile != ProfileLive || plan.Engine != config.EngineTimeSeries || plan.Topology != TopologyHub || plan.Env != core.RunEnvProd {
		t.Fatalf("default provider must plan a Hub time-series robot, got %+v", plan)
	}
	if !plan.Services.Notifier || !plan.Services.Crons || !plan.Services.Dashboard || !plan.Services.Profiles || plan.Services.VerifyAccounts {
		t.Errorf("Hub robots verify nothing themselves: %+v", plan.Services)
	}
	if !slices.Equal(plan.Accounts, []string{"default"}) {
		t.Errorf("accounts = %v", plan.Accounts)
	}
}

func TestRunPlanEmbeddedTopology(t *testing.T) {
	body := strings.Replace(timeSeriesExecutionYAML(), "execution:\n", "execution:\n  live_provider: custom\n", 1)
	plan, err := NewRunPlan(planSpec(t, body), CommandTrade)
	if err != nil {
		t.Fatal(err)
	}
	if plan.Topology != TopologyEmbedded || plan.Engine != config.EngineTimeSeries || !plan.Services.VerifyAccounts {
		t.Fatalf("a custom provider must plan an embedded, verified robot: %+v", plan)
	}
	dry := strings.Replace(body, "env: prod", "env: dry_run", 1)
	if _, err := NewRunPlan(planSpec(t, dry), CommandTrade); err == nil || !strings.Contains(err.Error(), "embedded live adapters are forbidden") {
		t.Fatalf("dry_run embedded plan error = %v", err)
	}
}

func TestRunPlanRefusals(t *testing.T) {
	prod := timeSeriesExecutionYAML()
	noExecution := prod[:strings.Index(prod, "execution:\n")]
	for _, tc := range []struct{ name, body, want string }{
		{"testnet on a venue without one", strings.NewReplacer("env: prod", "env: test", "venue: binance", "venue: mexc").Replace(prod), "has no test environment"},
		{"prod without execution", noExecution, "requires explicit execution ledger"},
	} {
		spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: tc.body}, false)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if _, planErr := NewRunPlan(spec, CommandTrade); planErr == nil || !strings.Contains(planErr.Error(), tc.want) {
			t.Errorf("%s: plan error = %v, want %q", tc.name, planErr, tc.want)
		}
	}
}

func TestLiveServicesByTopology(t *testing.T) {
	for _, tc := range []struct {
		topology Topology
		verify   bool
	}{{TopologyEmbedded, true}, {TopologyHub, false}} {
		got := liveServices(tc.topology)
		if got.VerifyAccounts != tc.verify || !got.Notifier || !got.Crons || !got.Dashboard || !got.Profiles {
			t.Errorf("%s: services = %+v", tc.topology, got)
		}
	}
}

// Legality rules shared with the Web preflight: unknown strategies, funding and adapter restrictions.
func TestValidateLiveRunPlanRules(t *testing.T) {
	spec := planSpec(t, timeSeriesExecutionYAML())
	u := spec.View()
	registered := func(string) bool { return true }
	if err := u.ValidateLiveRunPlan(config.LiveRunFacts{Hub: true}, registered); err != nil {
		t.Fatal(err)
	}
	err := u.ValidateLiveRunPlan(config.LiveRunFacts{Hub: true}, func(string) bool { return false })
	var planErr *config.RunPlanError
	if !asRunPlanError(err, &planErr) || planErr.Rule != config.RuleStrategyRegistered {
		t.Fatalf("unregistered strategy: %v", err)
	}
	dry := planSpec(t, strings.Replace(timeSeriesExecutionYAML(), "env: prod", "env: dry_run", 1)).View()
	if err := dry.ValidateLiveRunPlan(config.LiveRunFacts{Hub: true, FundingPolicies: []string{"required-stream"}}, nil); !asRunPlanError(err, &planErr) || planErr.Rule != config.RuleHubFunding {
		t.Fatalf("dry_run Hub funding: %v", err)
	}
	if err := dry.ValidateLiveRunPlan(config.LiveRunFacts{Hub: true, FundingPolicies: []string{"explicit-zero"}}, nil); err != nil {
		t.Fatalf("explicit-zero dry_run Hub must pass: %v", err)
	}
	if err := dry.ValidateLiveRunPlan(config.LiveRunFacts{Hub: false}, nil); !asRunPlanError(err, &planErr) || planErr.Rule != config.RuleEmbeddedForbidden {
		t.Fatalf("dry_run embedded: %v", err)
	}
}

func asRunPlanError(err error, target **config.RunPlanError) bool {
	pe, ok := err.(*config.RunPlanError)
	if ok {
		*target = pe
	}
	return ok
}
