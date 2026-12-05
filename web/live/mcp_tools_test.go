package live

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg/errs"
	"github.com/gofiber/fiber/v2"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

const liveMCPSecret = "test-live-mcp-token"

type liveMCPTestTransport struct {
	app            *fiber.App
	token, account string
	client         string
}

func (t liveMCPTestTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	req.Header.Set("X-Authorization", "Bearer "+t.token)
	req.Header.Set("X-Account", t.account)
	req.Header.Set("MCP-Client-Name", t.client)
	return t.app.Test(req, 5000)
}

func liveMCPTestApp(t *testing.T, cfg config.LiveMCPConfig) (*fiber.App, *apiHandlers) {
	t.Helper()
	deps := testHandlerDeps(t)
	deps.Accounts["blocked"] = &config.AccountConfig{NoTrade: true}
	deps.Accounts["no-manager"] = &config.AccountConfig{}
	deps.Accounts["foreign"] = &config.AccountConfig{}
	roles := map[string]string{"acc": "guest", "blocked": "guest", "no-manager": "guest"}
	deps.Config = config.NewSnapshotWithDirs(&config.Config{
		Name: "mcp-test", Accounts: deps.Accounts,
		Webhook: map[string]map[string]string{"webhook": {"url": "private-webhook"}},
		APIServer: &config.APIServerConfig{
			JWTSecretKey: liveMCPSecret, MCP: cfg,
			Users: []*config.UserConfig{
				{Username: "reader", Password: "private-password", AccRoles: roles},
				{Username: "operator", MCPLevel: "operate", AccRoles: roles},
				{Username: "trader", MCPLevel: "trade", AccRoles: roles},
				{Username: "typo", MCPLevel: "write", AccRoles: roles},
			},
		},
	}, t.TempDir(), "")
	h := newAPIHandlers(deps)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	auth := h.authMiddleware(liveMCPSecret)
	h.regApiBiz(app.Group("/api/bot", auth))
	h.regMCP(app, auth, cfg, nil)
	return app, h
}

func liveMCPToken(t *testing.T, user string) string {
	t.Helper()
	token, err := CreateAuthToken(user, liveMCPSecret, 1)
	if err != nil {
		t.Fatal(err)
	}
	return token
}

func liveMCPSession(t *testing.T, app *fiber.App, user, account string) (*protocol.ClientSession, context.Context) {
	t.Helper()
	return liveMCPSessionWithClient(t, app, user, account, "test-client")
}

func liveMCPSessionWithClient(t *testing.T, app *fiber.App, user, account, name string) (*protocol.ClientSession, context.Context) {
	t.Helper()
	ctx := t.Context()
	client := protocol.NewClient(&protocol.Implementation{Name: "wp7-tests"}, nil)
	session, err := client.Connect(ctx, &protocol.StreamableClientTransport{
		Endpoint: "http://localhost" + mcp.HTTPPath,
		HTTPClient: &http.Client{Transport: liveMCPTestTransport{
			app: app, token: liveMCPToken(t, user), account: account, client: name,
		}},
	}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = session.Close() })
	return session, ctx
}

func TestLiveMCPEndpointAuthentication(t *testing.T) {
	disabled, _ := liveMCPTestApp(t, config.LiveMCPConfig{})
	enabled, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true})
	h.deps.DefaultAccount = "acc"
	known := liveMCPToken(t, "reader")
	for _, tc := range []struct {
		name                   string
		app                    *fiber.App
		token, account, origin string
		status                 int
	}{
		{"disabled", disabled, known, "acc", "", 404},
		{"missing jwt", enabled, "", "acc", "", 401},
		{"invalid jwt", enabled, "invalid", "acc", "", 401},
		{"unknown user", enabled, liveMCPToken(t, "missing"), "acc", "", 401},
		{"missing account", enabled, known, "", "", 400},
		{"foreign account", enabled, known, "foreign", "", 403},
		{"other robot account", enabled, known, "blocked", "", 403},
		{"browser origin", enabled, known, "acc", "https://example.com", 403},
		{"get unsupported", enabled, known, "acc", "", 405},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodGet, mcp.HTTPPath, nil)
			if tc.token != "" {
				req.Header.Set("X-Authorization", "Bearer "+tc.token)
			}
			req.Header.Set("X-Account", tc.account)
			req.Header.Set("Origin", tc.origin)
			resp, err := tc.app.Test(req)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			if resp.StatusCode != tc.status {
				body, _ := io.ReadAll(resp.Body)
				t.Fatalf("status %d, want %d: %s", resp.StatusCode, tc.status, body)
			}
		})
	}
}

func TestLiveMCPToolLevels(t *testing.T) {
	read := []string{"get_balance", "get_bot_info", "get_config", "get_exec_status", "get_performance",
		"get_risk_summary", "list_orders", "list_strat_jobs", "query_series", "tail_log", "get_order_lifecycle",
		"get_shutdown_progress", "get_factor_state", "get_order_detail", "get_trade_diagnostics", "query_audit"}
	operate := append(slices.Clone(read), "close_order", "set_trading_switch")
	trade := append(slices.Clone(operate), "close_all_orders", "force_enter", "set_job_enabled", "set_job_params")
	for _, tc := range []struct {
		global, user string
		want         []string
	}{
		{"", "trader", read}, {"operate", "trader", operate}, {"trade", "reader", read},
		{"trade", "operator", operate}, {"trade", "trader", trade}, {"trade", "typo", read}, {"typo", "trader", read},
	} {
		t.Run(tc.global+"/"+tc.user, func(t *testing.T) {
			app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: tc.global})
			session, ctx := liveMCPSession(t, app, tc.user, "acc")
			list, err := session.ListTools(ctx, nil)
			if err != nil {
				t.Fatal(err)
			}
			var names []string
			for _, tool := range list.Tools {
				names = append(names, tool.Name)
			}
			slices.Sort(names)
			if want := slices.Sorted(slices.Values(tc.want)); !slices.Equal(names, want) {
				t.Fatalf("tools = %v, want %v", names, want)
			}
			if len(names) < len(trade) {
				result, err := session.CallTool(ctx, &protocol.CallToolParams{Name: "close_all_orders", Arguments: map[string]any{"idempotency_key": "x", "confirm": true}})
				if err == nil && !result.IsError {
					t.Fatal("hidden tool was callable")
				}
			}
		})
	}
}

type liveMCPOrderManager struct {
	biz.IOrderMgr
	exits []int64
}

func (m *liveMCPOrderManager) ExitOrder(order *ormo.InOutOrder, _ *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	m.exits = append(m.exits, order.ID)
	return order, nil
}

func callLiveMCP(t *testing.T, ctx context.Context, session *protocol.ClientSession, name string, args map[string]any) (mcp.Result, bool, string) {
	t.Helper()
	if args == nil {
		args = map[string]any{}
	}
	reply, err := session.CallTool(ctx, &protocol.CallToolParams{Name: name, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.Marshal(reply.StructuredContent)
	if err != nil {
		t.Fatal(err)
	}
	var result mcp.Result
	if len(raw) == 0 || json.Unmarshal(raw, &result) != nil {
		t.Fatalf("missing structured response: %s", raw)
	}
	return result, reply.IsError, string(raw)
}

func TestLiveMCPPreviewExecutionIdempotencyAndAudit(t *testing.T) {
	app, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	manager := &liveMCPOrderManager{}
	h.deps.Trading.SetOrderManager("acc", manager)
	orders, lock := h.openOrders("acc")
	lock.Lock()
	for id := range int64(3) {
		orders[id+1] = &ormo.InOutOrder{
			IOrder: &ormo.IOrder{ID: id + 1, Symbol: "ETH/USDT", Status: ormo.InOutStatusFullEnter},
			Enter:  &ormo.ExOrder{Average: 25, Filled: 4},
		}
	}
	lock.Unlock()
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	call := func(name string, args map[string]any, failed bool, want string) mcp.Result {
		t.Helper()
		result, isError, raw := callLiveMCP(t, ctx, session, name, args)
		if isError != failed || !strings.Contains(raw, want) {
			t.Fatalf("%s: %s, want failure=%t and %q", name, raw, failed, want)
		}
		return result
	}
	call("get_config", nil, false, `"name":"mcp-test"`)
	_, _, safeConfig := callLiveMCP(t, ctx, session, "get_config", nil)
	for _, secret := range []string{liveMCPSecret, "private-webhook", "private-password"} {
		if strings.Contains(safeConfig, secret) {
			t.Fatal("configuration contains a credential")
		}
	}
	first := call("list_orders", map[string]any{"limit": 2}, false, `"next_cursor":2`)
	call("list_orders", map[string]any{"limit": 2, "before_id": first.Source.NextCursor}, false, `"next_cursor":null`)
	call("set_trading_switch", map[string]any{"enabled": false, "disable_hours": 2, "confirm": true}, true, "idempotency_key")
	pause := map[string]any{"enabled": false, "disable_hours": 2, "idempotency_key": "pause"}
	call("set_trading_switch", pause, false, `"confirmation_required":true`)
	close := map[string]any{"idempotency_key": "close"}
	call("close_all_orders", close, false, `"notional":{"ETH/USDT":300},"order_count":3`)
	if len(manager.exits) != 0 || h.remote.EntryPauseUntil("acc") != 0 {
		t.Fatal("preview changed trading state")
	}
	pause["confirm"] = true
	call("set_trading_switch", pause, false, `"idempotent":false`)
	call("set_trading_switch", pause, false, `"idempotent":true`)
	rate := call("set_trading_switch", map[string]any{"enabled": true, "confirm": true, "idempotency_key": "resume"}, true, "rate limited")
	if rate.Error.Code != mcp.CodeRateLimited || !rate.Error.Retryable || rate.Error.RetryAfterMS <= 0 {
		t.Fatalf("unexpected rate limit: %+v", rate.Error)
	}
	if h.remote.EntryPauseUntil("acc") <= 0 {
		t.Fatal("confirmed pause was not applied")
	}
	close["confirm"] = true
	call("close_all_orders", close, false, `"close_count":3`)
	call("close_all_orders", close, false, `"idempotent":true`)
	if len(manager.exits) != 3 {
		t.Fatalf("expected one exit per order, got %v", manager.exits)
	}
	rows, err := h.remote.RemoteAudit(biz.RemoteAuditFilter{Account: "acc", Source: biz.RemoteSourceMCP, Actor: "trader/test-client", Limit: 10})
	if err != nil || len(rows) != 5 {
		t.Fatalf("MCP audit records = %+v, %v", rows, err)
	}
	second, secondCtx := liveMCPSessionWithClient(t, app, "trader", "acc", "replacement-client")
	_, failed, raw := callLiveMCP(t, secondCtx, second, "close_all_orders", close)
	if failed || !strings.Contains(raw, `"idempotent":true`) || len(manager.exits) != 3 {
		t.Fatalf("same principal replay = %s, exits %v", raw, manager.exits)
	}
	_, failed, raw = callLiveMCP(t, secondCtx, second, "close_all_orders", map[string]any{
		"confirm": true, "idempotency_key": "second-close",
	})
	if !failed || !strings.Contains(raw, "rate limited") {
		t.Fatalf("same principal rate limit = %s", raw)
	}
	rows, err = h.remote.RemoteAudit(biz.RemoteAuditFilter{Account: "acc", Source: biz.RemoteSourceMCP, Actor: "trader/replacement-client", Limit: 10})
	if err != nil || len(rows) != 2 {
		t.Fatalf("MCP audit records for second client = %+v, %v", rows, err)
	}
}

func TestLiveMCPReadOnlyAndNoTradeRejections(t *testing.T) {
	app, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	h.deps.Core.RunMode = core.RunModeData
	h.deps.Trading.SetOrderManager("blocked", &liveMCPOrderManager{})
	for _, tc := range []struct{ account, tool, reason string }{
		{"blocked", "close_all_orders", "no trade permission"},
		{"no-manager", "close_all_orders", errNoOrderManager},
		{"no-manager", "set_trading_switch", "robot is read-only: no order manager"},
	} {
		t.Run(tc.account+"/"+tc.tool, func(t *testing.T) {
			session, ctx := liveMCPSession(t, app, "trader", tc.account)
			for _, confirm := range []bool{false, true} {
				args := map[string]any{"idempotency_key": "reject", "confirm": confirm}
				if tc.tool == "set_trading_switch" {
					args["enabled"] = true
				}
				_, failed, raw := callLiveMCP(t, ctx, session, tc.tool, args)
				if !failed || !strings.Contains(raw, tc.reason) {
					t.Fatalf("expected %q, got %s", tc.reason, raw)
				}
			}
		})
	}
	req := httptest.NewRequest(http.MethodPost, "/api/bot/exit_order", strings.NewReader(`{"orderId":"all"}`))
	req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, "trader"))
	req.Header.Set("X-Account", "no-manager")
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(raw), errNoOrderManager) {
		t.Fatalf("HTTP refusal differs from MCP: %s", raw)
	}
}
