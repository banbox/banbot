package live

import (
	"context"
	"encoding/json"
	"github.com/banbox/banbot/biz"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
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
	return t.app.Test(req, 120000)
}

func liveMCPTestApp(t *testing.T, cfg config.LiveMCPConfig) (*fiber.App, *apiHandlers) {
	t.Helper()
	return liveMCPTestAppInDir(t, cfg, t.TempDir())
}

func liveMCPTestAppInDir(t *testing.T, cfg config.LiveMCPConfig, dataDir string) (*fiber.App, *apiHandlers) {
	t.Helper()
	return liveMCPTestAppWith(t, cfg, dataDir, nil)
}

// liveMCPTestAppWith is liveMCPTestAppInDir with a hook that binds services to the runtime before the handlers
// (and their MCP registry) are built.
func liveMCPTestAppWith(t *testing.T, cfg config.LiveMCPConfig, dataDir string, bind func(*biz.RuntimeDeps)) (*fiber.App, *apiHandlers) {
	t.Helper()
	deps := testHandlerDeps(t)
	if bind != nil {
		bind(deps)
	}
	deps.Core.SetMode(core.ModeLive)
	deps.Core.SetEnv(core.EnvDryRun)
	deps.Market = marketstate.NewMarketState()
	deps.Accounts.Map()["blocked"] = &config.AccountConfig{NoTrade: true}
	deps.Accounts.Map()["no-manager"] = &config.AccountConfig{}
	deps.Accounts.Map()["foreign"] = &config.AccountConfig{}
	roles := map[string]string{"acc": "guest", "blocked": "guest", "no-manager": "guest"}
	deps.Config = config.NewSpecWithDirs(&config.Config{
		Name: "mcp-test", Accounts: deps.AccountConfigs(),
		Webhook: map[string]map[string]string{"webhook": {"url": "private-webhook"}},
		APIServer: &config.APIServerConfig{
			JWTSecretKey: liveMCPSecret, MCP: cfg,
			Users: []*config.UserConfig{
				{Username: "reader", Password: "private-password", AccRoles: roles},
				{Username: "operator", MCPLevel: "operate", AccRoles: roles},
				{Username: "trader", Password: "requester-password", MCPLevel: "trade", AccRoles: roles},
				{Username: "trading-admin", Password: "mock-admin-password", MCPLevel: "trade", AccRoles: map[string]string{"acc": "admin", "no-manager": "admin"}},
				{Username: "approver", Password: liveApprovalPassword, AccRoles: map[string]string{"acc": "admin"}},
				{Username: "foreign-admin", Password: liveApprovalPassword, AccRoles: map[string]string{"foreign": "admin"}},
				{Username: "typo", MCPLevel: "write", AccRoles: roles},
			},
		},
	}, dataDir, "")
	h := newAPIHandlers(deps)
	h.InitApprovals(cfg)
	if h.Approvals != nil && h.Approvals.Store != nil {
		t.Cleanup(h.Approvals.Close)
	} else if cfg.Enable && cfg.Approvals.Enable && approval.ValidNode(cfg.Approvals.Node) {
		t.Fatal("expected the approval store to initialize")
	}
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	auth := h.AuthMiddleware(liveMCPSecret)
	h.RegApiBiz(app.Group("/api/bot", auth))
	h.regMCP(app, auth, cfg, nil)
	h.regMCPShared(app, cfg)
	// before the data directory is removed
	t.Cleanup(h.MCPCalls.Close)
	return app, h
}

func liveMCPToken(t *testing.T, user string) string {
	t.Helper()
	token, err := access.CreateAuthToken(user, liveMCPSecret, 1)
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
	h.Deps.DefaultAccount = "acc"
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
			resp, err := tc.app.Test(req, -1)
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
	read := []string{"get_account_snapshot", "get_balance", "get_bot_info", "get_config", "get_exec_status", "get_operation", "get_performance",
		"get_risk_summary", "list_orders", "list_refused_entries", "list_strat_jobs", "query_series", "tail_log", "get_order_lifecycle",
		"get_shutdown_progress", "get_factor_state", "get_order_detail", "get_trade_diagnostics", "query_audit",
		"get_inspect_result", "list_operations", "get_kill_switch", "list_approval_rules",
		"get_equity_curve", "get_strategy_equity", "get_today_stats", "get_statistics", "get_group_stats", "get_task_pairs", "list_incomes",
		"list_exchange_orders", "get_exchange_symbols", "get_hub_diagnostics", "get_private_exchange_data", "get_exchange_positions", "get_close_preview", "get_trade_download", "get_notification_status", "get_kline",
		"get_advice_status", "list_advice", "score_advice"}
	operate := append(slices.Clone(read), "close_order", "set_trading_switch", "trip_kill_switch", "refresh_wallet", "start_trade_download")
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
				result, err := session.CallTool(ctx, &protocol.CallToolParams{Name: "close_all_orders", Arguments: map[string]any{"idempotency_key": "x"}})
				if err == nil && !result.IsError {
					t.Fatal("hidden tool was callable")
				}
			}
		})
	}
}

type liveMCPOrderManager struct {
	acct.IOrderMgr
	mu     sync.Mutex
	exits  []int64
	fail   bool
	failID int64
	onExit func(*ormo.InOutOrder, *strat.ExitReq)
}

func (m *liveMCPOrderManager) ExitOrder(order *ormo.InOutOrder, req *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.exits = append(m.exits, order.ID)
	if m.onExit != nil {
		m.onExit(order, req)
	}
	if m.fail || m.failID == order.ID {
		return nil, errs.NewMsg(core.ErrRunTime, "mock exit failed")
	}
	return order, nil
}

func (m *liveMCPOrderManager) exitIDs() []int64 {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.exits)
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

func TestLiveMCPReadTools(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	seedLiveApprovalOrders(h, &liveMCPOrderManager{}, 1, 2, 3)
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
	for _, secret := range []string{liveMCPSecret, "private-webhook", "private-password", liveApprovalPassword} {
		if strings.Contains(safeConfig, secret) {
			t.Fatal("configuration contains a credential")
		}
	}
	first := call("list_orders", map[string]any{"limit": 2}, false, `"next_cursor":"Mg"`)
	call("list_orders", map[string]any{"limit": 2, "cursor": first.Source.NextCursor}, false, `"next_cursor":null`)
}

func TestLiveMCPReadOnlyAndNoTradeRejections(t *testing.T) {
	cfg := liveApprovalTestConfig()
	for _, account := range []string{"blocked", "no-manager"} {
		rule := cfg.Approvals.Rules[0]
		rule.Account = account
		cfg.Approvals.Rules = append(cfg.Approvals.Rules, rule)
	}
	app, h := liveMCPTestApp(t, cfg)
	h.Deps.Core.SetMode(core.ModeData)
	h.Deps.Trading.SetOrderManager("blocked", &liveMCPOrderManager{})
	for _, tc := range []struct{ account, tool, reason string }{
		{"blocked", "close_all_orders", "account cannot operate"},
		{"no-manager", "close_all_orders", "account cannot operate"},
		{"no-manager", "set_trading_switch", "account cannot operate"},
	} {
		t.Run(tc.account+"/"+tc.tool, func(t *testing.T) {
			session, ctx := liveMCPSession(t, app, "trader", tc.account)
			args := map[string]any{"idempotency_key": "reject"}
			if tc.tool == "set_trading_switch" {
				args["enabled"] = true
			}
			_, failed, raw := callLiveMCP(t, ctx, session, tc.tool, args)
			if !failed || !strings.Contains(raw, tc.reason) {
				t.Fatalf("expected %q, got %s", tc.reason, raw)
			}
		})
	}
	req := httptest.NewRequest(http.MethodPost, "/api/bot/exit_order", strings.NewReader(`{"order_id":"all"}`))
	req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, "trading-admin"))
	req.Header.Set("X-Account", "no-manager")
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(resp.Body)
	if !strings.Contains(string(raw), common.ErrNoOrderManager) {
		t.Fatalf("expected HTTP order-manager refusal: %s", raw)
	}
}
