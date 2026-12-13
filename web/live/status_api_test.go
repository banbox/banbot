package live

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	dataspider "github.com/banbox/banbot/data/spider"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/gofiber/fiber/v2"
)

func TestDashboardMarketSteadyPublication(t *testing.T) {
	now := int64(1_000_000)
	market := &common.DashboardMarket{NowMS: func() int64 { return now }}
	msg := &dataspider.SeriesMsg{Sid: 1, NotifySeries: dataspider.NotifySeries{
		TFSecs: 60, Rows: []*orm.DataSeries{{IsWarmUp: true}},
	}}
	h := newAPIHandlers(&biz.RuntimeDeps{
		Env: &rtenv.Env{},
	})
	market.Observe(msg)
	if got := h.DashboardRuntimeHealth(now, market).Market.State; got != "unknown" {
		t.Fatalf("status after warmup = %s", got)
	}
	msg.Rows[0].IsWarmUp = false
	market.Observe(msg)
	if allocs := testing.AllocsPerRun(100, func() {
		now++
		market.Observe(msg)
	}); allocs != 0 {
		t.Fatalf("allocations per steady publication = %v", allocs)
	}
	last := now
	now--
	market.Observe(msg)
	if got := h.DashboardRuntimeHealth(last+120_001, market).Market; got.State != "stalled" || got.UpdatedMS != last {
		t.Fatalf("status after 1m data expires = %+v", got)
	}
	msg.TFSecs = 300
	market.Observe(msg)
	if got := h.DashboardRuntimeHealth(last+120_001, market).Market; got.State != "normal" || got.UpdatedMS != last {
		t.Fatalf("status after the pair's period changes = %+v", got)
	}
	if allocs := testing.AllocsPerRun(100, func() {
		msg.TFSecs = 360 - msg.TFSecs
		now++
		market.Observe(msg)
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
				hub, err := hub.NewHub(func(context.Context, hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
					return hub.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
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
			market := dashboard.RegisterDashboardMarket(app, deps)
			server := &apiServer{marketFeed: market}
			server.PublishSeries(&dataspider.SeriesMsg{Sid: 1, NotifySeries: dataspider.NotifySeries{
				TFSecs: 5, Rows: []*orm.DataSeries{{EndMS: now}},
			}})
			RegisterBotAPI(app.Group("/api/bot"), deps)
			getStatus := func() dashboard.ExecutionStatus {
				t.Helper()
				code, body := doReq(t, app, http.MethodGet, "/api/bot/exec_status", "")
				var status dashboard.ExecutionStatus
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
			if before.LastReconciliation == nil || *before.LastReconciliation != (dashboard.DashboardSignal{State: "normal", UpdatedMS: now - 100}) ||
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
			if frozen.Health.Reconciliation != (dashboard.DashboardSignal{State: "error"}) ||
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
