package live

import (
	exacct "github.com/banbox/banbot/execution/account"

	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz/orders"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution/dnum"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/gofiber/fiber/v2"
)

type dashboardPairSource struct {
	data.CallbackTracker
	reads int
}

func (s *dashboardPairSource) DashboardFactorPairs() []runner.DashboardStrategyPairs {
	s.reads++
	return []runner.DashboardStrategyPairs{
		{Strategy: "spread", Available: true, Pairs: []runner.DashboardPair{{Kind: "static", Symbols: []string{"A", "B"}, Position: -1}}},
		{Strategy: "busy"},
	}
}

func TestFactorStatePairSourceScopeAndOptOut(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Config = config.NewSpec(&config.Config{
		Accounts: deps.AccountConfigs(),
		Policies: []*config.RunPolicyConfig{{More: map[string]any{"engine": config.EngineFactor}}},
	})
	source := &dashboardPairSource{}
	deps.Callbacks = source
	app := fiber.New()
	RegisterBotAPI(app, deps)
	status, body := doReq(t, app, http.MethodGet, "/factor_state", "")
	var state portfolio.FactorDashboardState
	if err := json.Unmarshal([]byte(body), &state); status != http.StatusOK || err != nil ||
		len(state.PairStates) != 2 || !state.PairStates[0].Available || state.PairStates[0].Pairs[0].Position != -1 ||
		state.PairStates[1].Available || source.reads != 1 {
		t.Fatalf("pair state response %d: %s (%v)", status, body, err)
	}
	status, body = doReq(t, app, http.MethodGet, "/factor_state?include_pairs=0", "")
	if status != http.StatusOK || strings.Contains(body, "pair_states") || source.reads != 1 {
		t.Fatalf("capability request read pairs: %d %s", status, body)
	}
	deps.DefaultAccount = "different"
	app = fiber.New()
	RegisterBotAPI(app, deps)
	status, body = doReq(t, app, http.MethodGet, "/factor_state", "")
	if status != http.StatusForbidden || source.reads != 1 {
		t.Fatalf("foreign account could read pairs: %d %s", status, body)
	}
}

func TestFactorStateTimeSeriesAndAccountScope(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	app := fiber.New()
	RegisterBotAPI(app, deps)
	status, body := doReq(t, app, http.MethodGet, "/factor_state", "")
	var result portfolio.FactorDashboardState
	if err := json.Unmarshal([]byte(body), &result); status != http.StatusOK || err != nil || result.Enabled || result.Positions == nil || len(result.Positions) != 0 {
		t.Fatalf("unexpected time-series response %d %s (%v)", status, body, err)
	}
	deps.DefaultAccount = "different"
	app = fiber.New()
	RegisterBotAPI(app, deps)
	status, body = doReq(t, app, http.MethodGet, "/factor_state", "")
	if status != http.StatusForbidden {
		t.Fatalf("unexpected account mismatch response %d %s", status, body)
	}
}

func TestFactorStateComparesStrategyLotsAndPreservesMissingValues(t *testing.T) {
	inst := ledger.Instrument{ID: "BTC"}
	snapshot := &ledger.AccountSnapshot{Lots: []ledger.VirtualLot{
		{Strategy: "alpha", ID: "factor:1", Instrument: inst, SignedSteps: -3},
		{Strategy: "alpha", ID: "factor:3", Instrument: inst, SignedSteps: 9},
		{Strategy: "time-series", ID: "order:1", Instrument: inst, SignedSteps: 12},
	}}
	plan := &hubpkg.DashboardTargetPlan{DecisionMS: 42, Targets: []ledger.ExecutableTarget{
		{Strategy: "alpha", Lot: "factor:1", Instrument: "BTC", SignedSteps: -10},
		{Strategy: "beta", Lot: "factor:1", Instrument: "BTC", SignedSteps: 4},
	}}
	state := portfolio.FactorStateFromLedger(false, plan, snapshot)
	if !state.Enabled || !state.LedgerReady || state.RebalanceMS != 42 || len(state.Positions) != 3 {
		t.Fatalf("unexpected ledger state %+v", state)
	}
	alpha, missing, beta := state.Positions[0], state.Positions[1], state.Positions[2]
	if *alpha.TargetSteps != "-10" || *alpha.ActualSteps != "-3" || *alpha.DeltaSteps != "-7" ||
		missing.TargetSteps != nil || missing.DeltaSteps != nil || *missing.ActualSteps != "9" ||
		*beta.ActualSteps != "0" || *beta.DeltaSteps != "4" {
		t.Fatalf("unexpected comparison %+v", state.Positions)
	}
	state = portfolio.FactorStateFromLedger(false, plan, nil)
	if state.LedgerReady || state.Positions[0].ActualSteps != nil || state.Positions[0].DeltaSteps != nil {
		t.Fatalf("missing ledger treated as flat %+v", state)
	}
}

func TestFactorStateHubTargetsAndOldHubFallback(t *testing.T) {
	ctx := context.Background()
	key := ledger.AccountKey{VenueSessionIdentity: "factor-dashboard", Account: "acc", SettlementDomain: "USDT"}
	registry := &exacct.AccountRegistry{}
	defer registry.Close()
	owner, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	paper, err := venue.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	service, err := exacct.NewSharedAccount(owner, exacct.SharedExecutionOptions{Memory: true, Adapter: paper})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	zeroTarget := ledger.ExecutableTarget{Strategy: "alpha", Lot: "factor:2", Instrument: "BTC"}
	carried := ledger.ExecutableTarget{Strategy: "beta", Lot: "factor:3", Instrument: "ETH", SignedSteps: -9}
	if err := service.Store().SavePlan(ctx, ledger.Plan{
		ID: "factor-dashboard-plan", Sequence: 1, DecisionMS: 42, ExpiresMS: 100,
		Targets: []ledger.ExecutableTarget{
			zeroTarget, carried,
			{Strategy: "timeseries", Lot: "order:4", Instrument: "ETH", SignedSteps: 1},
		},
		CarriedTargets: []ledger.ExecutableTarget{carried},
	}); err != nil {
		t.Fatal(err)
	}
	hub, err := hubpkg.NewHub(func(context.Context, hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
		return hubpkg.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	if err := hub.Register(ctx, hubpkg.HubAccountRegistration{Account: key, Env: "dry_run", Configuration: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	client := hubpkg.NewLocalHubPort(hub)
	deps := testHandlerDeps(t)
	deps.DefaultAccount = key.Account
	deps.Config = config.NewSpec(&config.Config{
		Accounts: deps.AccountConfigs(),
		Policies: []*config.RunPolicyConfig{{More: map[string]any{"engine": config.EngineFactor}}},
	})
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Account: key, Client: client}
	read := func() portfolio.FactorDashboardState {
		t.Helper()
		app := fiber.New()
		RegisterBotAPI(app, deps)
		status, body := doReq(t, app, http.MethodGet, "/factor_state", "")
		var result portfolio.FactorDashboardState
		if err := json.Unmarshal([]byte(body), &result); status != http.StatusOK || err != nil {
			t.Fatalf("factor state %d: %s (%v)", status, body, err)
		}
		return result
	}
	result := read()
	if !result.Enabled || !result.Hub || !result.LedgerReady || result.RebalanceMS != 42 || len(result.Positions) != 2 {
		t.Fatalf("unexpected Hub state %+v", result)
	}
	for i, want := range []string{"0", "-9"} {
		row := result.Positions[i]
		if row.TargetSteps == nil || *row.TargetSteps != want || row.ActualSteps == nil || *row.ActualSteps != "0" ||
			row.DeltaSteps == nil || *row.DeltaSteps != want {
			t.Errorf("unexpected Hub target %+v, want %s steps", row, want)
		}
	}

	deps.HubOrderBridge.Client = struct{ hubpkg.HubPort }{client}
	result = read()
	if !result.Enabled || !result.Hub || !result.LedgerReady || result.RebalanceMS != 0 || len(result.Positions) != 0 {
		t.Fatalf("Hub without target query lost ledger status: %+v", result)
	}

	deps.HubOrderBridge = nil
	release, err := orders.BindHubAccountReader(deps, client, key, ledger.PortfolioRisk{})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	result = read()
	if !result.Enabled || !result.Hub || !result.LedgerReady || result.RebalanceMS != 42 || len(result.Positions) != 2 {
		t.Fatalf("reader-only robot lost the accepted targets: %+v", result)
	}
	before, err := client.Snapshot(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	RegisterBotAPI(app, deps)
	status, body := doReq(t, app, http.MethodGet, "/exec_status?factor_targets=1", "")
	var detail dashboard.ExecutionStatus
	if err := json.Unmarshal([]byte(body), &detail); status != http.StatusOK || err != nil ||
		detail.Mode != "hub" || detail.Lots == nil || detail.Orders == nil || detail.FactorTargets == nil ||
		detail.FactorTargets.RebalanceMS != 42 || len(detail.FactorTargets.Positions) != 2 {
		t.Fatalf("reader-only execution response %d: %s (%v)", status, body, err)
	}
	status, body = doReq(t, app, http.MethodGet, "/exec_status", "")
	if status != http.StatusOK || strings.Contains(body, "factor_targets") {
		t.Fatalf("regular execution poll included optional target details: %d %s", status, body)
	}
	after, err := client.Snapshot(ctx, key)
	if err != nil || before.Checkpoint != after.Checkpoint {
		t.Fatalf("dashboard reads advanced the ledger: %d -> %d (%v)", before.Checkpoint, after.Checkpoint, err)
	}
	release()
	legacyClient := struct{ hubpkg.HubPort }{client}
	releaseOld, err := orders.BindHubAccountReader(deps, legacyClient, key, ledger.PortfolioRisk{})
	if err != nil {
		t.Fatal(err)
	}
	defer releaseOld()
	if result = read(); !result.LedgerReady || result.RebalanceMS != 0 || len(result.Positions) != 0 {
		t.Fatalf("old Hub reader lost its ledger fallback: %+v", result)
	}
}
