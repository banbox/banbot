package live

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/testkit"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

type openGateView struct {
	AllowOpen bool `json:"allow_open"`
	Reasons   []struct {
		Code string `json:"code"`
		By   string `json:"by"`
	} `json:"reasons"`
}

// GET/POST /api/bot/open_gate close and reopen the account entry gate, for the embedded account and a Hub
// account alike; the state shows in exec_status and survives a restart of the account.
func TestOpenGateAPIAndRestart(t *testing.T) {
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
				paper, err := testkit.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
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
			service, closeService := open()
			t.Cleanup(closeService)
			if mode == "hub" {
				hub, err := testkit.NewHub(func(context.Context, testkit.HubAccountRegistration) (testkit.HubAccountBinding, error) {
					return testkit.HubAccountBinding{Account: service, Shutdown: func() error { return nil }}, nil
				})
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = hub.Close() })
				if err := hub.Register(ctx, testkit.HubAccountRegistration{Account: key, Env: "prod", Configuration: json.RawMessage(`{}`)}); err != nil {
					t.Fatal(err)
				}
				deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Account: key, Client: testkit.NewLocalHubPort(hub)}
			} else {
				borrow := service.Borrow()
				t.Cleanup(borrow.Release)
				deps.SharedExecution = borrow
			}
			app := fiber.New()
			RegisterBotAPI(app.Group("/api/bot"), deps)
			read := func(path string) openGateView {
				t.Helper()
				code, body := doReq(t, app, http.MethodGet, path, "")
				var out openGateView
				if code != http.StatusOK || json.Unmarshal([]byte(body), &out) != nil {
					t.Fatalf("GET %s %d: %s", path, code, body)
				}
				return out
			}
			entryEnabled := func() *bool {
				t.Helper()
				code, body := doReq(t, app, http.MethodGet, "/api/bot/risk_summary", "")
				var out struct {
					EntryEnabled *bool `json:"entry_enabled"`
				}
				if code != http.StatusOK || json.Unmarshal([]byte(body), &out) != nil {
					t.Fatalf("GET risk_summary %d: %s", code, body)
				}
				return out.EntryEnabled
			}
			// an account that was never reconciled refuses entries, whatever its gate says
			if v := entryEnabled(); v == nil || *v {
				t.Fatalf("entry_enabled of an unready account = %v, want false", v)
			}
			service.Ready = true // as after the first reconciliation
			// an open gate is a known answer, also for a Hub robot without a local ledger owner
			if v := entryEnabled(); v == nil || !*v {
				t.Fatalf("entry_enabled with an open gate = %v, want true", v)
			}
			if g := read("/api/bot/open_gate"); !g.AllowOpen || len(g.Reasons) != 0 {
				t.Fatalf("a fresh account must be open: %+v", g)
			}
			if code, body := doReq(t, app, http.MethodPost, "/api/bot/open_gate", `{}`); code != http.StatusBadRequest {
				t.Fatalf("missing allow_open %d: %s", code, body)
			}
			if code, body := doReq(t, app, http.MethodPost, "/api/bot/open_gate", `{"allow_open":false,"note":"maintenance"}`); code != http.StatusOK {
				t.Fatalf("close %d: %s", code, body)
			}
			g := read("/api/bot/open_gate")
			if g.AllowOpen || len(g.Reasons) != 1 || g.Reasons[0].Code != "operator" {
				t.Fatalf("closed gate: %+v", g)
			}
			if v := entryEnabled(); v == nil || *v {
				t.Fatalf("entry_enabled with a closed gate = %v, want false", v)
			}
			var status struct {
				EntryGate openGateView `json:"entry_gate"`
			}
			if code, body := doReq(t, app, http.MethodGet, "/api/bot/exec_status", ""); code != http.StatusOK || json.Unmarshal([]byte(body), &status) != nil || status.EntryGate.AllowOpen {
				t.Fatalf("exec_status must expose the closed gate (%d): %s", code, body)
			}
			// the stored closure outlives the account: a new owner over the same store is closed
			if mode == "embedded" {
				closeService()
				again, closeAgain := open()
				defer closeAgain()
				if st, err := again.EntryGateStatus(ctx); err != nil || st.Open {
					t.Fatalf("restart lost the closed gate: %+v %v", st, err)
				}
				return
			}
			if code, body := doReq(t, app, http.MethodPost, "/api/bot/open_gate", `{"allow_open":true}`); code != http.StatusOK {
				t.Fatalf("reopen %d: %s", code, body)
			}
			if g := read("/api/bot/open_gate"); !g.AllowOpen {
				t.Fatalf("reopened gate: %+v", g)
			}
		})
	}
}

// Writing the gate needs the operate or trade role (or admin) on the account; anything else is 403 before the
// body is read, and a missing token is 401.
func TestOpenGateWriteRoles(t *testing.T) {
	cfg := &config.APIServerConfig{}
	roles := []string{"admin", "TrAdE", "operate", "viewer", ""}
	for _, role := range roles {
		cfg.Users = append(cfg.Users, &config.UserConfig{Username: "user-" + role, AccRoles: map[string]string{"acc": role}})
	}
	deps := testHandlerDeps(t)
	deps.Config = config.NewSpec(&config.Config{APIServer: cfg})
	h := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h.RegApiBiz(app.Group("/api/bot", h.AuthMiddleware(wp12Secret)))
	post := func(user, account string) int {
		req := httptest.NewRequest(http.MethodPost, "/api/bot/open_gate", strings.NewReader(`{"allow_open":false}`))
		req.Header.Set("Content-Type", "application/json")
		if user != "" {
			req.Header.Set("X-Authorization", "Bearer "+wp12Token(t, user, time.Now().Add(time.Hour)))
		}
		req.Header.Set("X-Account", account)
		return wp12Request(t, app, req).StatusCode
	}
	if got := post("", "acc"); got != http.StatusUnauthorized {
		t.Fatalf("no token = %d", got)
	}
	for _, role := range roles {
		allowed := role == "admin" || strings.EqualFold(role, "trade") || role == "operate"
		got := post("user-"+role, "acc")
		if (got == http.StatusForbidden) == allowed {
			t.Errorf("role %q: status %d, allowed %v", role, got, allowed)
		}
		if got := post("user-"+role, "foreign"); got != http.StatusForbidden {
			t.Errorf("role %q on a foreign account: %d", role, got)
		}
	}
}
