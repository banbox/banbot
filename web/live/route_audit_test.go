package live

import (
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

// routeClass is how a registered route of the authenticated API server is protected. Every route must be
// classified here: a route added without an entry fails TestLiveRoutesAreClassified, so exposure is a decision
// recorded in this table (and in doc/project/08), never the side effect of a forgotten middleware.
type routeClass int

const (
	// classPublic needs no login; the route authenticates the caller itself (credentials, pairing code, token).
	classPublic routeClass = iota + 1
	// classUser needs a valid login but names no account (market data, the logged-in user's own tokens).
	classUser
	// classAccount needs a login whose grants include the X-Account (or `account` query) of the request.
	classAccount
	// classAccountWrite is classAccount plus a per-account write role, always enforced.
	classAccountWrite
	// classAccountSelf is classAccount where the handler itself decides by role or admin password; a dedicated test proves it.
	classAccountSelf
	// classUserWrite is classUser plus "some write role on any account" when roles are enforced.
	classUserWrite
)

// liveRouteTable maps "METHOD path" to its class. The comment names the test that proves the route-specific part.
var liveRouteTable = map[string]routeClass{
	"GET /api/ping":              classPublic, // liveness
	"GET /api/auth_options":      classPublic, // login form options
	"GET /api/captcha_challenge": classPublic, // proof-of-work challenge, rate limited per IP (pow_captcha_test.go)
	"POST /api/login":            classPublic, // credentials in the body, login guard (login_guard_test.go)
	"POST /api/strat_call":       classPublic, // API password in the body, strict write roles (TestStrategyCallStrictWriteRoles)
	"POST /api/connect/exchange": classPublic, // single-use pairing code (connect_api_test.go)

	"GET /api/kline/all_inds":        classUser,
	"POST /api/kline/calc_ind":       classUser,
	"GET /api/kline/csv/list":        classUser,
	"POST /api/kline/csv/data":       classUser,
	"GET /api/kline/data_sources":    classUser,
	"GET /api/kline/hist":            classUser,
	"GET /api/kline/order_excursion": classUser,
	"GET /api/kline/series":          classUser,
	"GET /api/kline/symbols":         classUser,
	"GET /api/ws/ohlcv":              classUser,
	"POST /api/kline/csv/upload":     classUserWrite, // TestLiveCSVUploadNeedsWriteRole

	"GET /api/bot/version":         classUser,
	"GET /api/bot/connect/tokens":  classUser,        // lists the tokens of the logged-in user only
	"POST /api/bot/connect/revoke": classUser,        // revokes a token created by the logged-in user only
	"POST /api/bot/connect/code":   classAccountSelf, // administrator of every scoped account (connect_api_test.go)

	"GET /api/inspect_result": classAccount, // account from the query

	"POST /api/bot/calc_profits":                classAccountWrite, // trade
	"POST /api/bot/close_exg_pos":               classAccountWrite, // trade
	"POST /api/bot/position_mode":               classAccountWrite, // admin
	"POST /api/bot/delay_entry":                 classAccountWrite, // trade
	"POST /api/bot/exit_order":                  classAccountWrite, // trade
	"POST /api/bot/force_enter":                 classAccountWrite, // trade
	"POST /api/bot/open_gate":                   classAccountWrite, // operate or trade (open_gate_api_test.go)
	"POST /api/bot/refresh_wallet":              classAccountWrite, // operate
	"PUT /api/bot/rules":                        classAccountWrite, // trade (rules_api.go)
	"POST /api/bot/rules/replay":                classAccountWrite, // trade
	"POST /api/bot/rules/kill":                  classAccountWrite, // operate
	"POST /api/bot/set_entry_pause":             classAccountWrite, // trade
	"POST /api/bot/set_job_enabled":             classAccountWrite, // trade
	"POST /api/bot/set_job_params":              classAccountWrite, // trade
	"POST /api/bot/start_trade_download":        classAccountWrite, // operate
	"POST /api/bot/advice/posture":              classAccountWrite, // admin, dry_run only (advice_api_test.go)
	"POST /api/bot/config_edit_preview":         classAccountSelf,  // administrator (config_edit_test)
	"POST /api/bot/config_edit_apply":           classAccountSelf,  // administrator (config_edit_test)
	"POST /api/bot/kill_switch":                 classAccountSelf,  // trip: write role, reset: administrator + password (killswitch tests)
	"POST /api/bot/order_halt":                  classAccountSelf,  // administrator (order_halt_api_test.go)
	"POST /api/bot/risk_freeze":                 classAccountSelf,  // administrator + password (risk_freeze_api_test.go)
	"POST /api/bot/risk_freeze/align":           classAccountSelf,  // administrator + password (risk_freeze_api_test.go)
	"POST /api/bot/approval/approve":            classAccountSelf,  // administrator + password (approval_api_test.go)
	"POST /api/bot/approval/reject":             classAccountSelf,
	"POST /api/bot/approval/verify":             classAccountSelf,
	"POST /api/bot/script_approvals/approve":    classAccountSelf, // administrator + password (script_preauth_api_test.go)
	"POST /api/bot/script_approvals/reject":     classAccountSelf,
	"POST /api/bot/script_preauth":              classAccountSelf,
	"POST /api/bot/script_preauth/resume":       classAccountSelf,
	"POST /api/bot/script_preauth/revoke":       classAccountSelf, // write role
	"POST /api/bot/settings_notifications_test": classAccountSelf, // administrator (settings_diagnostics_test.go)
	"POST /api/bot/agent/chat":                  classAccountSelf, // the Agent acts through the MCP registry at the login's level (agent_api_test.go)
	"POST /api/bot/agent/model_test":            classAccount,
	"POST /api/bot/agent/ui_result":             classAccountSelf,
	"POST /api/bot/agent/cancel":                classAccountSelf, // acts only on the caller's own conversations (web/agent sessions_test.go)
	"POST /api/bot/agent/sessions/update":       classAccountSelf,
	"POST /api/bot/agent/sessions/delete":       classAccountSelf,
}

// readAccountPrefix routes (GET under /api/bot) default to classAccount.
func classOf(method, path string) (routeClass, bool) {
	if c, ok := liveRouteTable[method+" "+path]; ok {
		return c, true
	}
	if path == "/api/mcp" {
		// the MCP transport answers every method; the token level caps the tools (mcp_*_test.go)
		return classAccountSelf, true
	}
	if method == http.MethodGet && strings.HasPrefix(path, "/api/bot/") {
		return classAccount, true
	}
	return 0, false
}

func newRouteAuditApp(t *testing.T) *fiber.App {
	t.Helper()
	deps := testHandlerDeps(t)
	cfg := &config.APIServerConfig{JWTSecretKey: wp12Secret,
		MCP: config.LiveMCPConfig{Enable: true, Level: "trade"},
		Users: []*config.UserConfig{
			{Username: "reader", Password: "p", AccRoles: map[string]string{"acc": "read"}, MCPLevel: "read"},
			{Username: "stranger", Password: "p", AccRoles: map[string]string{"other": "admin"}, MCPLevel: "trade"},
			{Username: "operator", Password: "p", AccRoles: map[string]string{"acc": "operate"}, MCPLevel: "trade"},
			{Username: "admin", Password: "p", AccRoles: map[string]string{"acc": "admin"}, MCPLevel: "trade"},
		}}
	deps.Config = config.NewSpec(&config.Config{APIServer: cfg, Accounts: map[string]*config.AccountConfig{"acc": {}}})
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	h := newAPIHandlers(deps)
	h.mountShared(app, cfg)
	h.mountAccount(app, cfg, deps)
	return app
}

func auditRoutes(app *fiber.App) (routes [][2]string) {
	seen := map[string]bool{}
	for _, r := range app.GetRoutes(true) {
		key := r.Method + " " + r.Path
		if r.Method == http.MethodHead || seen[key] {
			continue
		}
		seen[key] = true
		routes = append(routes, [2]string{r.Method, r.Path})
	}
	sort.Slice(routes, func(i, j int) bool { return routes[i][1]+routes[i][0] < routes[j][1]+routes[j][0] })
	return routes
}

func auditStatus(t *testing.T, app *fiber.App, method, path, user, account string) int {
	t.Helper()
	target := path
	if path == "/api/inspect_result" && account != "" {
		target += "?account=" + account
	}
	req := httptest.NewRequest(method, target, strings.NewReader("{}"))
	req.Header.Set("Content-Type", "application/json")
	if account != "" {
		req.Header.Set("X-Account", account)
	}
	if user != "" {
		req.Header.Set("X-Authorization", "Bearer "+wp12Token(t, user, time.Now().Add(time.Hour)))
	}
	rsp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatalf("%s %s: %v", method, path, err)
	}
	rsp.Body.Close()
	return rsp.StatusCode
}

func TestLiveRoutesAreClassified(t *testing.T) {
	app := newRouteAuditApp(t)
	registered := map[string]bool{}
	for _, r := range auditRoutes(app) {
		registered[r[0]+" "+r[1]] = true
		if _, ok := classOf(r[0], r[1]); !ok {
			t.Errorf("route %s %s has no entry in liveRouteTable: classify its protection", r[0], r[1])
		}
	}
	for key := range liveRouteTable {
		if !registered[key] && !strings.Contains(key, "/api/mcp") {
			t.Errorf("liveRouteTable names %s, which is not registered", key)
		}
	}
}

// Walks every registered route: without credentials only the classified public routes answer; a login without a
// grant on the account is refused by every account route; a read-only role cannot reach a role-gated write; and
// an account route without the X-Account never reaches its handler.
func TestLiveRoutesRefuseUnauthenticatedForeignAndUnderprivileged(t *testing.T) {
	app := newRouteAuditApp(t)
	for _, r := range auditRoutes(app) {
		method, path := r[0], r[1]
		class, ok := classOf(method, path)
		if !ok {
			continue
		}
		name := method + " " + path
		if class == classPublic {
			if got := auditStatus(t, app, method, path, "", ""); got == http.StatusUnauthorized {
				t.Errorf("%s: public route answered 401 without credentials", name)
			}
			continue
		}
		if got := auditStatus(t, app, method, path, "", "acc"); got != http.StatusUnauthorized {
			t.Errorf("%s: no credentials = %d, want 401", name, got)
		}
		if got := auditStatus(t, app, method, path, "mallory", "acc"); got != http.StatusUnauthorized {
			t.Errorf("%s: token of an unknown user = %d, want 401", name, got)
		}
		switch class {
		case classAccount, classAccountWrite, classAccountSelf:
			if path == "/api/bot/connect/code" {
				continue // the account of a pairing code is named in its scope, not the header (connect_api_test.go)
			}
			if got := auditStatus(t, app, method, path, "stranger", "acc"); got != http.StatusForbidden {
				t.Errorf("%s: login without a grant on the account = %d, want 403", name, got)
			}
			if strings.HasPrefix(path, "/api/bot/") {
				if got := auditStatus(t, app, method, path, "admin", ""); got < 400 || got == http.StatusUnauthorized {
					t.Errorf("%s: no X-Account = %d, want a client error", name, got)
				}
			}
		}
		switch class {
		case classAccountWrite, classUserWrite:
			if got := auditStatus(t, app, method, path, "reader", "acc"); got != http.StatusForbidden {
				t.Errorf("%s: read-only role = %d, want 403", name, got)
			}
			if got := auditStatus(t, app, method, path, "operator", "acc"); got == http.StatusForbidden && class == classUserWrite {
				t.Errorf("%s: operate role = %d, want it allowed", name, got)
			}
		}
	}
}

// The CSV upload writes into the data directory; the chart API is open to every login, so the upload alone
// needs a write role (and a login even when the chart reads are open).
func TestLiveCSVUploadNeedsWriteRole(t *testing.T) {
	app := newRouteAuditApp(t)
	for _, tc := range []struct {
		user string
		want int
	}{{"reader", http.StatusForbidden}, {"stranger", http.StatusBadRequest}, {"operator", http.StatusBadRequest}, {"admin", http.StatusBadRequest}} {
		// 400 is the handler's "file is required": the guards let the request through
		if got := auditStatus(t, app, http.MethodPost, "/api/kline/csv/upload", tc.user, "acc"); got != tc.want {
			t.Errorf("%s upload = %d, want %d", tc.user, got, tc.want)
		}
	}
}
