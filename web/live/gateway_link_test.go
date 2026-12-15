package live

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/gofiber/fiber/v2"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

const (
	linkClientToken = "link_client_token_0123456789_abcdefghijk"
	linkEnv         = "BANBOT_GATEWAY_LINK_TEST_TOKEN"
)

// linkTestApp is a robot with approvals whose rules know the local principal "gateway:agent".
func linkTestApp(t *testing.T) (*fiber.App, *apiHandlers) {
	t.Helper()
	cfg := liveApprovalTestConfig()
	cfg.Approvals.Rules = []config.LiveMCPApprovalRule{{
		Principal: "gateway:agent", Account: "acc", Actions: []string{"pause_entries", "resume_entries", "close_order"},
		Pairs: []string{"ETH/USDT"}, Strategies: []string{"test-strategy"},
		MaxOrder: map[string]float64{"USDT": 1000, "legal": 1000}, MaxCumulative: map[string]float64{"USDT": 5000, "legal": 5000},
		MaxCalls: 20, MaxInFlight: 8,
	}}
	deps := testHandlerDeps(t)
	deps.Core.SetMode(core.ModeLive)
	deps.Core.SetEnv(core.EnvDryRun)
	deps.Market = marketstate.NewMarketState()
	deps.DefaultAccount = "acc"
	roles := map[string]string{"acc": "guest"}
	deps.Config = config.NewSpecWithDirs(&config.Config{
		Name: "link-test", Accounts: deps.AccountConfigs(),
		APIServer: &config.APIServerConfig{
			JWTSecretKey: liveMCPSecret, MCP: cfg,
			Users: []*config.UserConfig{
				{Username: "gateway:agent", MCPLevel: "trade", AccRoles: roles},
				{Username: "approver", Password: liveApprovalPassword, AccRoles: map[string]string{"acc": "admin"}},
			},
		},
	}, t.TempDir(), "")
	h := newAPIHandlers(deps)
	h.InitApprovals(cfg)
	if h.Approvals == nil {
		t.Fatal("approvals did not initialize")
	}
	t.Cleanup(h.Approvals.Close)
	app := fiber.New(fiber.Config{ErrorHandler: base.ErrHandler})
	auth := h.AuthMiddleware(liveMCPSecret)
	h.RegApiBiz(app.Group("/api/bot", auth))
	return app, h
}

type linkGateway struct {
	srv                *httptest.Server
	gw                 *gateway.Gateway
	nodeToken, session string
}

func startLinkGateway(t *testing.T, writes []string) *linkGateway {
	return startLinkGatewayFor(t, writes, "acc")
}

// startLinkGatewayFor is a gateway whose node "robot" and the client grant cover the given accounts.
func startLinkGatewayFor(t *testing.T, writes []string, accounts ...string) *linkGateway {
	t.Helper()
	dir := t.TempDir()
	clients, nodes, conf := filepath.Join(dir, "clients.json"), filepath.Join(dir, "nodes.json"), filepath.Join(dir, "gw.json")
	now := time.Now().UTC()
	grant := map[string]any{"sha256": fmt.Sprintf("%x", sha256.Sum256([]byte(linkClientToken))), "subject": "agent", "audience": "link-test",
		"issued_at": now.Add(-time.Minute), "expires_at": now.Add(time.Hour), "grants": map[string][]string{"robot": accounts}}
	if len(writes) > 0 {
		grant["write_actions"] = map[string][]string{"robot": writes}
	}
	for path, value := range map[string]any{clients: map[string]any{"tokens": []any{grant}, "revoked_sha256": []string{}},
		conf: map[string]any{"audience": "link-test", "token_file": clients, "node_token_file": nodes}} {
		raw, _ := json.Marshal(value)
		if err := writeTestFile(path, raw); err != nil {
			t.Fatal(err)
		}
	}
	token, err := gateway.IssueNodeToken(nodes, "robot", "Robot One", "", accounts, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	g, err := gateway.Load(conf)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(g.Handler())
	t.Cleanup(func() { g.Close(); srv.Close() })
	return &linkGateway{srv: srv, gw: g, nodeToken: token}
}

type bearer string

func (b bearer) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.Header.Set("Authorization", "Bearer "+string(b))
	return http.DefaultTransport.RoundTrip(r)
}

func (lg *linkGateway) client(t *testing.T) *protocol.ClientSession {
	t.Helper()
	c := protocol.NewClient(&protocol.Implementation{Name: "fleet-test"}, nil)
	s, err := c.Connect(t.Context(), &protocol.StreamableClientTransport{
		Endpoint: lg.srv.URL + mcp.HTTPPath, HTTPClient: &http.Client{Transport: bearer(linkClientToken)}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func linkCall(t *testing.T, s *protocol.ClientSession, tool string, args map[string]any) (map[string]any, bool) {
	t.Helper()
	if args == nil {
		args = map[string]any{}
	}
	res, err := s.CallTool(t.Context(), &protocol.CallToolParams{Name: tool, Arguments: args})
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(res.StructuredContent)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return out, res.IsError
}

func (lg *linkGateway) online(t *testing.T, s *protocol.ClientSession, want bool) {
	t.Helper()
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		out, _ := linkCall(t, s, "list_nodes", nil)
		if items, _ := out["data"].([]any); len(items) == 1 && items[0].(map[string]any)["online"] == want {
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("node never became online=%v", want)
}

func linkConfig(lg *linkGateway, t *testing.T, writes ...string) config.GatewayLinkConfig {
	t.Setenv(linkEnv, lg.nodeToken)
	return config.GatewayLinkConfig{Enable: true, URL: lg.srv.URL, NodeID: "robot", Label: "Robot One", TokenEnv: linkEnv,
		DashboardURL: "https://bot.example.net", WriteActions: writes}
}

func TestGatewayLinkServesReadsAndReconnects(t *testing.T) {
	_, h := linkTestApp(t)
	lg := startLinkGateway(t, nil)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := h.StartGatewayLink(ctx, linkConfig(lg, t), nil); err != nil {
		t.Fatal(err)
	}
	session := lg.client(t)
	lg.online(t, session, true)
	out, failed := linkCall(t, session, "get_risk_summary", map[string]any{"node": "robot", "account": "acc"})
	data, _ := out["data"].(map[string]any)
	if failed || data["node"] != "robot" || data["data_at"] == nil {
		t.Fatalf("read through the link failed: %v", out)
	}
	// Tools outside the read allowlist never reach the robot's registry.
	out, failed = linkCall(t, session, "get_config", map[string]any{"node": "robot", "account": "acc"})
	if !failed {
		t.Fatalf("gateway exposes get_config: %v", out)
	}
	// Dropping every link makes the robot reconnect by itself.
	lg.gw.Close()
	lg.online(t, session, true)
	if out, failed := linkCall(t, session, "get_risk_summary", map[string]any{"node": "robot", "account": "acc"}); failed {
		t.Fatalf("read after reconnect failed: %v", out)
	}
}

func TestGatewayLinkRequiresSingleBoundAccountAndSafeConfig(t *testing.T) {
	_, h := linkTestApp(t)
	lg := startLinkGateway(t, nil)
	good := linkConfig(lg, t)
	h.Deps.DefaultAccount = ""
	if _, err := h.NewGatewayLink(good, nil); err == nil {
		t.Fatal("link started without a bound account")
	}
	h.Deps.DefaultAccount = "acc"
	for name, mutate := range map[string]func(*config.GatewayLinkConfig){
		"plain ws remote":  func(c *config.GatewayLinkConfig) { c.URL = "ws://gateway.example.net" },
		"path":             func(c *config.GatewayLinkConfig) { c.URL = "wss://gateway.example.net/x" },
		"userinfo":         func(c *config.GatewayLinkConfig) { c.URL = "wss://u:p@gateway.example.net" },
		"bad node":         func(c *config.GatewayLinkConfig) { c.NodeID = "a b" },
		"both token":       func(c *config.GatewayLinkConfig) { c.TokenFile = "/x" },
		"unknown write":    func(c *config.GatewayLinkConfig) { c.WriteActions = []string{"approve_operation"} },
		"reset forbidden":  func(c *config.GatewayLinkConfig) { c.WriteActions = []string{"reset_kill_switch"} },
		"bad grant":        func(c *config.GatewayLinkConfig) { c.Grants = map[string][]string{"a b": {"acc"}} },
		"bad dashboardurl": func(c *config.GatewayLinkConfig) { c.DashboardURL = "javascript:alert(1)" },
		// the gateway rejects these announcements, so the link must refuse them before it dials
		"remote http dashboard": func(c *config.GatewayLinkConfig) { c.DashboardURL = "http://bot.example.net" },
		"dashboard path":        func(c *config.GatewayLinkConfig) { c.DashboardURL = "https://bot.example.net/ui" },
		"dashboard query":       func(c *config.GatewayLinkConfig) { c.DashboardURL = "https://bot.example.net/?a=1" },
	} {
		cfg := good
		mutate(&cfg)
		if _, err := h.NewGatewayLink(cfg, nil); err == nil {
			t.Fatalf("%s: accepted", name)
		}
	}
	// A node token is mandatory; an unprefixed secret (for example the static pull credential) is refused.
	t.Setenv(linkEnv, strings.Repeat("a", 40))
	if _, err := h.NewGatewayLink(good, nil); err == nil || strings.Contains(err.Error(), strings.Repeat("a", 40)) {
		t.Fatalf("an unprefixed credential was accepted or echoed: %v", err)
	}
}

func linkFrame(id, name, args string, write bool) gateway.Frame {
	f := gateway.Frame{Type: gateway.FrameReq, ID: id, Name: name, Arguments: json.RawMessage(args), Subject: "agent", Account: "acc",
		TS: time.Now().UnixMilli()}
	if write {
		f.Write, f.Nonce = true, "nonce-"+id+"-0123456789"
	}
	return f
}

func TestGatewayLinkRejectsReplaysAndOverreach(t *testing.T) {
	_, h := linkTestApp(t)
	lg := startLinkGateway(t, nil)
	cfg := linkConfig(lg, t, "set_trading_switch")
	cfg.Grants = map[string][]string{"agent": {"acc"}, "other": {"elsewhere"}}
	l, err := h.NewGatewayLink(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	status := func(f gateway.Frame) (int, string) {
		res := l.Handle(t.Context(), f)
		var body struct {
			Error *mcp.ToolError `json:"error"`
		}
		_ = json.Unmarshal(res.Body, &body)
		stage := ""
		if body.Error != nil {
			stage = body.Error.Stage
		}
		return res.Status, stage
	}
	if s, _ := status(linkFrame("r1", "get_risk_summary", `{}`, false)); s != 200 {
		t.Fatalf("baseline read: %d", s)
	}
	if s, stage := status(linkFrame("r1", "get_risk_summary", `{}`, false)); s != http.StatusConflict || stage != "replay" {
		t.Fatalf("replayed frame ID: %d %s", s, stage)
	}
	stale := linkFrame("r2", "get_risk_summary", `{}`, false)
	stale.TS = time.Now().Add(-5 * time.Minute).UnixMilli()
	if s, stage := status(stale); s != http.StatusConflict || stage != "replay" {
		t.Fatalf("stale timestamp: %d %s", s, stage)
	}
	first := linkFrame("w1", "set_trading_switch", `{"idempotency_key":"k1","enabled":false,"disable_hours":1}`, true)
	second := linkFrame("w2", "set_trading_switch", `{"idempotency_key":"k2","enabled":false,"disable_hours":1}`, true)
	second.Nonce = first.Nonce
	if s, _ := status(first); s != 200 {
		t.Fatalf("baseline write: %d", s)
	}
	if s, stage := status(second); s != http.StatusConflict || stage != "replay" {
		t.Fatalf("replayed nonce with a fresh ID: %d %s", s, stage)
	}
	cases := map[string]gateway.Frame{
		"other account": func() gateway.Frame {
			f := linkFrame("a1", "get_risk_summary", `{}`, false)
			f.Account = "elsewhere"
			return f
		}(),
		"subject not in": func() gateway.Frame {
			f := linkFrame("a2", "get_risk_summary", `{}`, false)
			f.Subject = "stranger"
			return f
		}(),
		"subject wrong acc": func() gateway.Frame {
			f := linkFrame("a3", "get_risk_summary", `{}`, false)
			f.Subject = "other"
			return f
		}(),
		"read not allowed": linkFrame("a4", "get_config", `{}`, false),
		"write as read":    linkFrame("a5", "set_trading_switch", `{}`, false),
		"write not listed": linkFrame("a6", "close_order", `{"idempotency_key":"k","order_id":1}`, true),
		"approve":          linkFrame("a7", "approve_operation", `{"id":"x"}`, true),
		"reset":            linkFrame("a8", "reset_kill_switch", `{}`, true),
		"confirm true":     linkFrame("a9", "set_trading_switch", `{"idempotency_key":"k","enabled":true,"confirm":true}`, true),
	}
	for name, f := range cases {
		if s, _ := status(f); s != http.StatusForbidden {
			t.Fatalf("%s: status %d, want 403", name, s)
		}
	}
	noNonce := linkFrame("b1", "set_trading_switch", `{"idempotency_key":"k","enabled":true}`, true)
	noNonce.Nonce = ""
	badArgs := linkFrame("b2", "get_risk_summary", `[]`, false)
	noID := linkFrame("", "get_risk_summary", `{}`, false)
	for name, f := range map[string]gateway.Frame{"no nonce": noNonce, "array arguments": badArgs, "no id": noID} {
		if s, _ := status(f); s != http.StatusBadRequest {
			t.Fatalf("%s: status %d, want 400", name, s)
		}
	}
	// The probe path confirms authorization without running anything.
	probe := linkFrame("p1", "get_risk_summary", `{}`, false)
	probe.AuthorizeOnly = true
	if res := l.Handle(t.Context(), probe); res.Status != http.StatusNoContent || !res.Ack {
		t.Fatalf("probe: %+v", res)
	}
}

// The gateway only files a request. The local rule table, the local user and a local administrator decide.
func TestGatewayWritesStillNeedLocalAdministrator(t *testing.T) {
	app, h := linkTestApp(t)
	seedLiveApprovalOrders(h, &liveMCPOrderManager{})
	lg := startLinkGateway(t, []string{"set_trading_switch", "close_order"})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := h.StartGatewayLink(ctx, linkConfig(lg, t, "set_trading_switch"), nil); err != nil {
		t.Fatal(err)
	}
	session := lg.client(t)
	lg.online(t, session, true)
	before := h.Remote.EntryPauseUntil("acc")

	out, failed := linkCall(t, session, "set_trading_switch", map[string]any{"node": "robot", "account": "acc",
		"idempotency_key": "gw-1", "enabled": false, "disable_hours": 2})
	if failed {
		t.Fatalf("request was refused: %v", out)
	}
	receipt := out["data"].(map[string]any)["data"].(map[string]any)
	id, _ := receipt["approval_id"].(string)
	if receipt["approval_url"] != "https://bot.example.net/dash/approvals?id="+id || receipt["status"] != "pending" ||
		!strings.Contains(fmt.Sprint(receipt["approval_notice"]), "dashboard") {
		t.Fatalf("unexpected receipt: %v", receipt)
	}
	record, err := h.Approvals.Store.Get(h.Approvals.Policy.Node, "acc", id)
	if err != nil || record.Applicant != "gateway:agent" || !strings.HasPrefix(record.Actor, "gateway:agent/") || record.Status != "pending" {
		t.Fatalf("applicant must be the mapped local principal: %+v %v", record, err)
	}
	if h.Remote.EntryPauseUntil("acc") != before {
		t.Fatal("the request already changed the robot")
	}
	// The requester can read its own request through the gateway but cannot decide it.
	if out, failed := linkCall(t, session, "get_operation", map[string]any{"node": "robot", "account": "acc", "id": id}); failed {
		t.Fatalf("get_operation: %v", out)
	}
	status, _ := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "gateway:agent", "acc", "")
	if status == http.StatusOK || status == http.StatusAccepted || h.Remote.EntryPauseUntil("acc") != before {
		t.Fatalf("the gateway principal approved its own request (%d)", status)
	}
	// An action the robot itself does not accept from the gateway is refused even if the gateway token allows it.
	if out, failed := linkCall(t, session, "close_order", map[string]any{"node": "robot", "account": "acc", "idempotency_key": "gw-2", "order_id": 5}); !failed {
		t.Fatalf("close_order passed although the robot did not enable it: %v", out)
	}
	// Only a local administrator completes the approval.
	if status, body := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword); status != http.StatusOK && status != http.StatusAccepted {
		t.Fatalf("administrator approval returned %d: %s", status, body)
	}
	if done := waitLiveApproval(t, app, id); done["status"] != "succeeded" {
		t.Fatalf("approval did not complete: %v", done)
	}
	if h.Remote.EntryPauseUntil("acc") <= h.NowMS() {
		t.Fatal("the approved pause did not take effect")
	}
}

func TestGatewayWriteWithoutLocalUserIsDenied(t *testing.T) {
	_, h := linkTestApp(t)
	lg := startLinkGateway(t, []string{"set_trading_switch"})
	cfg := linkConfig(lg, t, "set_trading_switch")
	l, err := h.NewGatewayLink(cfg, nil)
	if err != nil {
		t.Fatal(err)
	}
	f := linkFrame("u1", "set_trading_switch", `{"idempotency_key":"k","enabled":false,"disable_hours":1}`, true)
	f.Subject = "nobody" // no local user "gateway:nobody"
	res := l.Handle(t.Context(), f)
	var body mcp.Result
	_ = json.Unmarshal(res.Body, &body)
	if body.Error == nil || body.Error.Stage != "authorization" {
		t.Fatalf("an unmapped gateway subject filed a request: %s", res.Body)
	}
}

func writeTestFile(path string, raw []byte) error { return os.WriteFile(path, raw, 0o600) }

// A hello the gateway rejects ("rejected": here the account is not bound to the node token) repeats until the
// configuration changes: the link reports it and stops instead of reconnecting forever.
func TestGatewayLinkStopsOnPermanentRejection(t *testing.T) {
	_, h := linkTestApp(t)
	lg := startLinkGateway(t, nil)
	nodes := filepath.Join(t.TempDir(), "nodes.json")
	token, err := gateway.IssueNodeToken(nodes, "robot", "Robot One", "", []string{"other"}, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	// a gateway that only knows the node token of another account
	conf := filepath.Join(t.TempDir(), "gw.json")
	clients := filepath.Join(t.TempDir(), "clients.json")
	for path, value := range map[string]any{clients: map[string]any{"tokens": []any{}, "revoked_sha256": []string{}},
		conf: map[string]any{"audience": "link-test", "token_file": clients, "node_token_file": nodes}} {
		raw, _ := json.Marshal(value)
		if err := writeTestFile(path, raw); err != nil {
			t.Fatal(err)
		}
	}
	g, err := gateway.Load(conf)
	if err != nil {
		t.Fatal(err)
	}
	var dials atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		dials.Add(1)
		g.Handler().ServeHTTP(w, r)
	}))
	t.Cleanup(func() { g.Close(); srv.Close() })
	lg.nodeToken, lg.srv = token, srv
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	if err := h.StartGatewayLink(ctx, linkConfig(lg, t), nil); err != nil {
		t.Fatal(err)
	}
	// the minimum reconnect delay is one second: a retrying link would have dialled again by now
	time.Sleep(2500 * time.Millisecond)
	if n := dials.Load(); n != 1 {
		t.Fatalf("the link dialled %d times after a permanent rejection, want 1", n)
	}
}
