package live

import (
	"context"
	"encoding/json"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/rtenv"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/orm"
	"github.com/gofiber/fiber/v2"
)

func TestDashboardMarketSteadyPublication(t *testing.T) {
	now := int64(1_000_000)
	market := &dashboardMarket{nowMS: func() int64 { return now }}
	msg := &data.SeriesMsg{Sid: 1, NotifySeries: data.NotifySeries{
		TFSecs: 60, Rows: []*orm.DataSeries{{IsWarmUp: true}},
	}}
	h := &apiHandlers{deps: &biz.RuntimeDeps{
		Env: &rtenv.Env{},
	}}
	market.observe(msg)
	if got := h.dashboardRuntimeHealth(now, market).Market.State; got != "unknown" {
		t.Fatalf("status after warmup = %s", got)
	}
	msg.Rows[0].IsWarmUp = false
	market.observe(msg)
	if allocs := testing.AllocsPerRun(100, func() {
		now++
		market.observe(msg)
	}); allocs != 0 {
		t.Fatalf("allocations per steady publication = %v", allocs)
	}
	last := now
	now--
	market.observe(msg)
	if got := h.dashboardRuntimeHealth(last+120_001, market).Market; got.State != "stalled" || got.UpdatedMS != last {
		t.Fatalf("status after 1m data expires = %+v", got)
	}
	msg.TFSecs = 300
	market.observe(msg)
	if got := h.dashboardRuntimeHealth(last+120_001, market).Market; got.State != "normal" || got.UpdatedMS != last {
		t.Fatalf("status after the pair's period changes = %+v", got)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		msg.TFSecs = 360 - msg.TFSecs
		now++
		market.observe(msg)
	}); allocs != 0 {
		t.Fatalf("allocations per publication with alternating periods = %v", allocs)
	}
}

func TestDashboardStatusRuntimeForms(t *testing.T) {
	for _, tc := range []struct {
		name, mode, env string
		sender          bool
	}{
		{"embedded", "embedded", "prod", true},
		{"hub", "hub", "prod", true},
		{"hub-paper", "hub", "dry_run", false},
		{"paper", "embedded", "dry_run", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			deps := testHandlerDeps(t)
			deps.DefaultAccount = "acc"
			deps.Core.SetEnv(core.ParseEnv(tc.env))
			deps.Core.SetBotRunning(true)
			now := time.Now().UnixMilli()
			deps.Clock.SetTimeMS(now)
			key := ledger.AccountKey{VenueSessionIdentity: "dashboard", Account: "acc", SettlementDomain: "USDT"}
			registry := &account.AccountRegistry{}
			owner, err := registry.Acquire(key)
			if err != nil {
				t.Fatal(err)
			}
			paper, err := venue.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
			if err != nil {
				t.Fatal(err)
			}
			opts := account.SharedExecutionOptions{Memory: !tc.sender, Adapter: paper, AuthoritativeSnapshot: true}
			if tc.sender {
				dir := t.TempDir()
				opts.StorePath = filepath.Join(dir, "ledger.db")
				opts.SenderLeaseDir = dir
			}
			service, err := account.NewSharedAccount(owner, opts)
			if err != nil {
				t.Fatal(err)
			}
			borrow := service.Borrow()
			t.Cleanup(func() {
				borrow.Release()
				registry.Close()
				_ = service.Close()
			})
			if _, err := service.Store().Reconcile(ctx, store.AccountReconciliation{
				ID: "dashboard-reconcile", AtMS: now - 100, AccountCash: dnum.Zero,
			}); err != nil {
				t.Fatal(err)
			}
			if tc.mode == "hub" {
				hub, err := hubpkg.NewHub(func(context.Context, hubpkg.HubAccountRegistration) (hubpkg.HubAccountBinding, error) {
					return hubpkg.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = hub.Close() })
				if err := hub.Register(ctx, hubpkg.HubAccountRegistration{Account: key, Env: tc.env, Configuration: json.RawMessage(`{}`)}); err != nil {
					t.Fatal(err)
				}
				deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Account: key, Client: hubpkg.NewLocalHubPort(hub)}
			} else {
				deps.SharedExecution = borrow
			}

			app := fiber.New()
			market := registerDashboardMarket(app, deps)
			server := &apiServer{marketFeed: market}
			server.PublishSeries(&data.SeriesMsg{Sid: 1, NotifySeries: data.NotifySeries{
				TFSecs: 5, Rows: []*orm.DataSeries{{EndMS: now}},
			}})
			RegisterBotAPI(app.Group("/api/bot"), deps)
			getStatus := func() executionStatus {
				t.Helper()
				code, body := doReq(t, app, http.MethodGet, "/api/bot/exec_status", "")
				var status executionStatus
				if code != 200 || json.Unmarshal([]byte(body), &status) != nil {
					t.Fatalf("status %d: %s", code, body)
				}
				return status
			}
			before := getStatus()
			if before.Mode != tc.mode || before.Environment != tc.env || before.Currency != "USDT" ||
				before.Health.Process.State != "normal" || before.Health.Market.State != "normal" ||
				before.Health.Connection.State != "normal" || (before.SenderPID != nil) != tc.sender ||
				before.Lots == nil || before.Orders == nil {
				t.Fatalf("unexpected status: %+v", before)
			}
			if before.SenderPID != nil && *before.SenderPID != os.Getpid() {
				t.Fatalf("unexpected sender PID %d", *before.SenderPID)
			}
			if before.LastReconciliation == nil || *before.LastReconciliation != (dashboardSignal{"normal", now - 100}) ||
				before.LastLossStop != nil {
				t.Fatalf("unexpected history: %+v", before)
			}
			deps.Clock.SetTimeMS(now + 16_000)
			after := getStatus()
			if after.Health.Market.State != "stalled" || after.Health.Market.UpdatedMS != now ||
				after.Health.Process != before.Health.Process || after.Health.Reconciliation != before.Health.Reconciliation ||
				after.Health.Connection.State != before.Health.Connection.State {
				t.Fatalf("market timeout changed unrelated signals: %+v to %+v", before.Health, after.Health)
			}
			if err := borrow.Freeze("dashboard-freeze", now+16_001); err != nil {
				t.Fatal(err)
			}
			frozen := getStatus()
			if frozen.Health.Reconciliation != (dashboardSignal{State: "error"}) ||
				frozen.LastReconciliation == nil || *frozen.LastReconciliation != *before.LastReconciliation {
				t.Fatalf("freeze changed committed reconciliation history: %+v", frozen)
			}
		})
	}
}

func TestDashboardRiskMissingFieldsRemainNull(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.Accounts.Get("acc").NoTrade = true
	app := fiber.New()
	RegisterBotAPI(app, deps)
	code, body := doReq(t, app, http.MethodGet, "/risk_summary", "")
	result := make(map[string]any)
	if code != 200 || json.Unmarshal([]byte(body), &result) != nil {
		t.Fatalf("risk %d: %s", code, body)
	}
	for _, name := range []string{"gross_exposure", "positions", "margin_used", "daily_drawdown", "account_drawdown"} {
		if value, ok := result[name]; !ok || value != nil {
			t.Errorf("%q = %v, want null", name, value)
		}
	}
	if result["entry_enabled"] != false {
		t.Errorf("NoTrade account enabled entry: %s", body)
	}
}
