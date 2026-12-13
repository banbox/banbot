package live

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/gofiber/fiber/v2"
)

func TestHubDiagnosticsAccountAccess(t *testing.T) {
	const privateText = "private-owner-socket"
	app, journal, token := lifecycleDashboardApp(t, nil)
	journal.Record(privateText, privateText)
	journal.BeginStop()
	for _, tc := range []struct {
		name, account, token, query string
		status                      int
	}{
		{"unauthenticated", "acc", "", "?x=1", http.StatusUnauthorized},
		{"outside JWT roles", "private", token, "?x=1", http.StatusForbidden},
		{"outside robot scope", "other", token, "?x=1", http.StatusForbidden},
		{"authorized", "acc", token, "?account=other&path=private-owner-socket", http.StatusOK},
		{"status contract unchanged", "acc", token, "", http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := "/api/bot/exec_status"
			if tc.query != "" {
				path = "/api/bot/hub_diagnostics"
			}
			req := httptest.NewRequest(http.MethodGet, path, nil)
			req.Header.Set("X-Account", tc.account)
			if tc.token != "" {
				req.Header.Set("X-Authorization", "Bearer "+tc.token)
			}
			res := wp12Request(t, app, req)
			defer res.Body.Close()
			if res.StatusCode != tc.status {
				t.Fatalf("HTTP status = %d, want %d", res.StatusCode, tc.status)
			}
			if res.StatusCode != http.StatusOK {
				return
			}
			var body struct{ Diagnostics json.RawMessage }
			if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			if tc.query == "" {
				if body.Diagnostics != nil {
					t.Fatalf("diagnostics must be opt-in: %s", body.Diagnostics)
				}
				return
			}
			if res.Header.Get("Cache-Control") != "no-store" || strings.Contains(string(body.Diagnostics), privateText) {
				t.Fatal("diagnostics must be non-cacheable and exclude unknown labels")
			}
			var diagnostic dashboard.HubDiagnostics
			if err := json.Unmarshal(body.Diagnostics, &diagnostic); err != nil {
				t.Fatal(err)
			}
			if diagnostic.Account != "acc" || diagnostic.Ledger != "disabled" ||
				diagnostic.Backlog != nil || diagnostic.Robot.State != "ready" || diagnostic.Owner.State != "disabled" {
				t.Fatalf("unexpected evidence: %+v", diagnostic)
			}
			if diagnostic.Robot.Runs == nil || diagnostic.Robot.Runs.Current == nil {
				t.Fatal("missing current robot shutdown evidence")
			}
			for _, event := range diagnostic.Robot.Runs.Current.Events {
				if event.Kind == "order_finality" && event.Result == "not_performed" {
					return
				}
			}
			t.Fatal("missing shutdown order-finality evidence")
		})
	}
}

type diagnosticsHubPort struct {
	account.HubPort
	err   error
	reads int
}

func (p *diagnosticsHubPort) Snapshot(_ context.Context, _ ledger.AccountKey) (ledger.AccountSnapshot, error) {
	p.reads++
	return ledger.AccountSnapshot{
		ExternalPositions: []ledger.VirtualLot{{SignedSteps: -2}, {SignedSteps: 0}},
		Orders: []ledger.StoredOrder{
			{State: ledger.OrderFilled}, {State: ledger.OrderUnknown}, {State: ledger.OrderSending},
		},
	}, p.err
}

func TestHubDiagnosticsUsesBoundLedger(t *testing.T) {
	for _, tc := range []struct {
		account, state string
		err            error
		status         int
	}{
		{"other", "", nil, http.StatusForbidden},
		{"acc", "ready", nil, http.StatusOK},
		{"acc", "offline", account.ErrHubRequestFailed, http.StatusOK},
		{"acc", "missing", account.ErrHubOperationFailed, http.StatusOK},
	} {
		t.Run(tc.account+"/"+tc.state, func(t *testing.T) {
			port := &diagnosticsHubPort{err: tc.err}
			deps := testHandlerDeps(t)
			deps.DefaultAccount = ""
			deps.HubOrderBridge = &biz.HubOrderBridgeConfig{
				Account: ledger.AccountKey{Account: "acc", SettlementDomain: "USDT", VenueSessionIdentity: "node"},
				Client:  port,
			}
			h := newAPIHandlers(deps)
			app := fiber.New()
			api := app.Group("/api/bot", func(c *fiber.Ctx) error {
				c.Locals("accounts", map[string]string{"acc": "read", "other": "read"})
				return c.Next()
			})
			h.MountDashboardOps(api)
			req := httptest.NewRequest(http.MethodGet, "/api/bot/hub_diagnostics", nil)
			req.Header.Set("X-Account", tc.account)
			res := wp12Request(t, app, req)
			defer res.Body.Close()
			if res.StatusCode != tc.status {
				t.Fatalf("HTTP status = %d, want %d", res.StatusCode, tc.status)
			}
			if tc.status != http.StatusOK {
				if port.reads != 0 {
					t.Fatal("unauthorized account reached the Hub snapshot reader")
				}
				return
			}
			var body dashboard.ExecutionStatus
			if err := json.NewDecoder(res.Body).Decode(&body); err != nil {
				t.Fatal(err)
			}
			d := body.Diagnostics
			if d == nil || d.Ledger != tc.state || d.Robot.State != "disabled" {
				t.Fatalf("unexpected diagnostics: %+v", d)
			}
			if tc.state == "ready" {
				if d.AccountStatus != "missing" || d.Owner.State != "missing" || d.Backlog == nil ||
					*d.Backlog != (dashboard.HubLedgerBacklog{InFlight: 2, Uncertain: 2, UnassignedPosition: 1}) {
					t.Fatalf("unexpected account or backlog evidence: %+v", d)
				}
			} else if d.Backlog != nil || d.Owner.State != tc.state {
				t.Fatalf("unavailable ledger returned evidence: %+v", d)
			}
		})
	}
}
