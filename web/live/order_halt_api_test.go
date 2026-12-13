package live

import (
	"context"
	"encoding/json"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/banbox/banbot/core"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	hubpkg "github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	"github.com/banbox/banbot/web/live/orders"
	"github.com/gofiber/fiber/v2"
)

// An account that was halted by the order-rate guard before a restart comes back halted; the dashboard shows it
// (status.order_halt and GET order_halt) and the explicit reset (POST order_halt) resumes sending, for the
// embedded account and for a Hub account alike.
func TestOrderHaltStatusAndResetAfterRestart(t *testing.T) {
	for _, mode := range []string{"embedded", "hub"} {
		t.Run(mode, func(t *testing.T) {
			ctx := context.Background()
			deps := testHandlerDeps(t)
			deps.DefaultAccount = "acc"
			deps.Core.SetEnv(core.EnvProd)
			dir := t.TempDir()
			key := ledger.AccountKey{VenueSessionIdentity: "dashboard", Account: "acc", SettlementDomain: "USDT"}
			open := func() (*account.SharedAccount, func()) {
				registry := &account.AccountRegistry{}
				owner, err := registry.Acquire(key)
				if err != nil {
					t.Fatal(err)
				}
				paper, err := venue.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
				if err != nil {
					t.Fatal(err)
				}
				service, err := account.NewSharedAccount(owner, account.SharedExecutionOptions{
					StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: dir, Adapter: paper, AuthoritativeSnapshot: true})
				if err != nil {
					t.Fatal(err)
				}
				return service, func() { registry.Close(); _ = service.Close() }
			}
			// the previous process tripped the guard and stored the halt, then went away
			before, closeBefore := open()
			since := time.Now().Add(-time.Hour).UnixMilli()
			record, _ := json.Marshal(map[string]any{"halted": true, "since_ms": since, "sent": 301, "limit": 300, "window_ms": 60000, "reason": account.HaltReasonRate})
			if err := before.Store().SaveStrategyCheckpoint(ctx, "account-risk", "order-halt-v1", record); err != nil {
				t.Fatal(err)
			}
			closeBefore()

			service, closeService := open()
			t.Cleanup(closeService)
			if mode == "hub" {
				hub, err := hub.NewHub(func(context.Context, hub.HubAccountRegistration) (hub.HubAccountBinding, error) {
					return hub.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = hub.Close() })
				if err := hub.Register(ctx, hubpkg.HubAccountRegistration{Account: key, Env: "prod", Configuration: json.RawMessage(`{}`)}); err != nil {
					t.Fatal(err)
				}
				deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Account: key, Client: hubpkg.NewLocalHubPort(hub)}
			} else {
				borrow := service.Borrow()
				t.Cleanup(borrow.Release)
				deps.SharedExecution = borrow
			}
			app := fiber.New()
			RegisterBotAPI(app.Group("/api/bot"), deps)
			read := func() (halt orders.OrderHaltStatus, canReset bool) {
				t.Helper()
				code, body := doReq(t, app, http.MethodGet, "/api/bot/order_halt", "")
				var out struct {
					OrderHalt orders.OrderHaltStatus `json:"order_halt"`
					CanReset  bool                   `json:"can_reset"`
				}
				if code != http.StatusOK || json.Unmarshal([]byte(body), &out) != nil {
					t.Fatalf("GET order_halt %d: %s", code, body)
				}
				return out.OrderHalt, out.CanReset
			}
			halt, canReset := read()
			if !halt.Halted || !halt.Restored || halt.SinceMS != since || halt.Limit != 300 || halt.WindowMS != 60000 || halt.Reason != account.HaltReasonRate || !canReset {
				t.Fatalf("after the restart: %+v (can reset %v)", halt, canReset)
			}
			if code, body := doReq(t, app, http.MethodPost, "/api/bot/order_halt", `{"action":"explode"}`); code != http.StatusBadRequest {
				t.Fatalf("unknown action %d: %s", code, body)
			}
			if halt, _ := read(); !halt.Halted {
				t.Fatal("a refused request cleared the halt")
			}
			if code, body := doReq(t, app, http.MethodPost, "/api/bot/order_halt", `{"action":"reset"}`); code != http.StatusOK {
				t.Fatalf("reset %d: %s", code, body)
			}
			if halt, _ := read(); halt.Halted {
				t.Fatalf("still halted after the reset: %+v", halt)
			}
			if service.OrderHalt().Halted {
				t.Fatal("the account keeps the halt")
			}
			// the reset is stored: the next restart is not halted either
			closeService()
			after, closeAfter := open()
			defer closeAfter()
			if after.OrderHalt().Halted {
				t.Fatal("a reset halt came back after another restart")
			}
		})
	}
}
