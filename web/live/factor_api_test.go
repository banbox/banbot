package live

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution"
	"github.com/gofiber/fiber/v2"
	"github.com/shopspring/decimal"
)

func TestFactorStateTimeSeriesAndAccountScope(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	app := fiber.New()
	RegisterBotAPI(app, *deps)
	status, body := doReq(t, app, http.MethodGet, "/factor_state", "")
	var result factorDashboardState
	if err := json.Unmarshal([]byte(body), &result); status != http.StatusOK || err != nil || result.Enabled || result.Positions == nil || len(result.Positions) != 0 {
		t.Fatalf("unexpected time-series response %d %s (%v)", status, body, err)
	}
	deps.DefaultAccount = "different"
	app = fiber.New()
	RegisterBotAPI(app, *deps)
	status, body = doReq(t, app, http.MethodGet, "/factor_state", "")
	if status != http.StatusForbidden {
		t.Fatalf("unexpected account mismatch response %d %s", status, body)
	}
}

func TestFactorStateComparesStrategyLotsAndPreservesMissingValues(t *testing.T) {
	inst := execution.Instrument{ID: "BTC"}
	snapshot := &execution.AccountSnapshot{Lots: []execution.VirtualLot{
		{Strategy: "alpha", ID: "factor:1", Instrument: inst, SignedSteps: -3},
		{Strategy: "alpha", ID: "factor:3", Instrument: inst, SignedSteps: 9},
		{Strategy: "time-series", ID: "order:1", Instrument: inst, SignedSteps: 12},
	}}
	plan := &execution.DashboardTargetPlan{DecisionMS: 42, Targets: []execution.ExecutableTarget{
		{Strategy: "alpha", Lot: "factor:1", Instrument: "BTC", SignedSteps: -10},
		{Strategy: "beta", Lot: "factor:1", Instrument: "BTC", SignedSteps: 4},
	}}
	state := factorStateFromLedger(false, plan, snapshot)
	if !state.Enabled || !state.LedgerReady || state.RebalanceMS != 42 || len(state.Positions) != 3 {
		t.Fatalf("unexpected ledger state %+v", state)
	}
	alpha, missing, beta := state.Positions[0], state.Positions[1], state.Positions[2]
	if *alpha.TargetSteps != "-10" || *alpha.ActualSteps != "-3" || *alpha.DeltaSteps != "-7" ||
		missing.TargetSteps != nil || missing.DeltaSteps != nil || *missing.ActualSteps != "9" ||
		*beta.ActualSteps != "0" || *beta.DeltaSteps != "4" {
		t.Fatalf("unexpected comparison %+v", state.Positions)
	}
	state = factorStateFromLedger(false, plan, nil)
	if state.LedgerReady || state.Positions[0].ActualSteps != nil || state.Positions[0].DeltaSteps != nil {
		t.Fatalf("missing ledger treated as flat %+v", state)
	}
}

func TestFactorStateHubTargetsAndOldHubFallback(t *testing.T) {
	ctx := context.Background()
	key := execution.AccountKey{VenueSessionIdentity: "factor-dashboard", Account: "acc", SettlementDomain: "USDT"}
	registry := &execution.AccountRegistry{}
	defer registry.Close()
	owner, err := registry.Acquire(key)
	if err != nil {
		t.Fatal(err)
	}
	paper, err := execution.NewPaperAdapter(decimal.NewFromInt(1000), decimal.Zero, decimal.Zero)
	if err != nil {
		t.Fatal(err)
	}
	service, err := execution.NewSharedAccount(owner, execution.SharedExecutionOptions{Memory: true, Adapter: paper})
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()
	zeroTarget := execution.ExecutableTarget{Strategy: "alpha", Lot: "factor:2", Instrument: "BTC"}
	carried := execution.ExecutableTarget{Strategy: "beta", Lot: "factor:3", Instrument: "ETH", SignedSteps: -9}
	if err := service.Store().SavePlan(ctx, execution.Plan{
		ID: "factor-dashboard-plan", Sequence: 1, DecisionMS: 42, ExpiresMS: 100,
		Targets: []execution.ExecutableTarget{
			zeroTarget, carried,
			{Strategy: "timeseries", Lot: "order:4", Instrument: "ETH", SignedSteps: 1},
		},
		CarriedTargets: []execution.ExecutableTarget{carried},
	}); err != nil {
		t.Fatal(err)
	}
	hub, err := execution.NewHub(func(context.Context, execution.HubAccountRegistration) (execution.HubAccountBinding, error) {
		return execution.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	defer hub.Close()
	if err := hub.Register(ctx, execution.HubAccountRegistration{Account: key, Env: "dry_run", Configuration: json.RawMessage(`{}`)}); err != nil {
		t.Fatal(err)
	}
	client := execution.NewLocalHubPort(hub)
	deps := testHandlerDeps(t)
	deps.DefaultAccount = key.Account
	deps.Config = config.NewSnapshot(&config.Config{
		Accounts:  deps.Accounts,
		RunPolicy: []*config.RunPolicyConfig{{More: map[string]any{"engine": config.EngineFactor}}},
	})
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Account: key, Client: client}
	read := func() factorDashboardState {
		t.Helper()
		app := fiber.New()
		RegisterBotAPI(app, *deps)
		status, body := doReq(t, app, http.MethodGet, "/factor_state", "")
		var result factorDashboardState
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

	deps.HubOrderBridge.Client = struct{ execution.HubPort }{client}
	result = read()
	if !result.Enabled || !result.Hub || !result.LedgerReady || result.RebalanceMS != 0 || len(result.Positions) != 0 {
		t.Fatalf("Hub without target query lost ledger status: %+v", result)
	}

	deps.HubOrderBridge = nil
	release, err := biz.BindHubAccountReader(*deps, client, key, execution.PortfolioRisk{})
	if err != nil {
		t.Fatal(err)
	}
	defer release()
	result = read()
	if !result.Enabled || !result.Hub || result.LedgerReady || result.RebalanceMS != 0 || len(result.Positions) != 0 {
		t.Fatalf("reader-only robot returned unexpected state: %+v", result)
	}
}
