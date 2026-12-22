package live

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	datasource "github.com/banbox/banbot/data/source"
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	faccount "github.com/banbox/banbot/factor/account"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/gorilla/websocket"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

// accountRuntime is one account of a multi-account run: a real runtime whose orders go through the shared-account
// order manager onto a paper venue, exactly as a robot's runtime is composed, with the dashboard dependencies a
// server needs bound on top.
type accountRuntime struct {
	name    string
	deps    *biz.RuntimeDeps
	manager account.IOrderMgr
	job     *strat.StratJob
	adapter *faccount.PaperAdapter
}

func newAccountRuntime(t *testing.T, process *runtime.Process, name, env, dataDir string, apiCfg *config.APIServerConfig, accounts map[string]*config.AccountConfig) *accountRuntime {
	t.Helper()
	dir := t.TempDir()
	unit := ledger.Instrument{ID: "BTC", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USDT", QuantityStep: dnum.RequireFromString("0.1"),
		ContractSize: dnum.NewFromInt(1), PriceTick: dnum.NewFromInt(1), MoneyScale: 3}
	adapter, err := faccount.NewPaperAdapter(dnum.NewFromInt(1000), dnum.Zero, dnum.Zero)
	if err != nil {
		t.Fatal(err)
	}
	key := ledger.AccountKey{VenueSessionIdentity: dir, Account: name, SettlementDomain: "USDT"}
	opts := &exacct.SharedExecutionOptions{StorePath: filepath.Join(dir, "ledger.db"), SenderLeaseDir: filepath.Join(dir, "leases"), Adapter: adapter,
		AuthoritativeSnapshot: true, Timing: exacct.ExecutionTiming{ReportJoinTimeout: 2 * time.Second, OperationTimeout: 2 * time.Second}}
	bridge := &biz.SharedOrderBridgeConfig{Version: "v1", Instruments: map[string]ledger.Instrument{"BTC": unit},
		Strategies: map[string]biz.SharedStrategyBinding{"legacy": {ID: "ts", StakeNAVFraction: dnum.RequireFromString("0.1"), MaxNotional: dnum.NewFromInt(1000)}},
		Risk: ledger.PortfolioRisk{MarginRate: dnum.RequireFromString("0.1"), MaxAccountMargin: dnum.NewFromInt(1000), MaxVirtualGross: dnum.NewFromInt(1000),
			StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"ts": dnum.NewFromInt(1000)}},
		Quote: func(_ string, now int64) (ledger.VisibleQuote, error) {
			price := dnum.NewFromInt(100)
			return ledger.VisibleQuote{Bid: price, Ask: price, AtMS: now, ReceivedMS: now, ValidUntilMS: now + 60000, Bar: 1}, nil
		}, IntentTTLMS: 60000}
	rt, err := process.NewRuntime(runtime.Options{Mode: core.RunModeBackTest, AccountOwnerKey: &key, SharedExecution: opts, SharedOrderBridge: bridge})
	if err != nil {
		t.Fatal(err)
	}
	rt.Clock.SetTimeMS(100)
	for _, event := range []ledger.CashEvent{
		{ID: "deposit", Kind: ledger.ExternalCashChange, AccountDelta: dnum.NewFromInt(1000), Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(1000)}}, AtMS: 100},
		{ID: "allocate", Kind: ledger.CapitalTransfer, Postings: []ledger.CashPosting{{Amount: dnum.NewFromInt(-1000)}, {Strategy: "ts", Amount: dnum.NewFromInt(1000)}}, AtMS: 100}} {
		if err := rt.SharedExecution().CashEvent(event); err != nil {
			t.Fatal(err)
		}
	}
	if err := rt.SharedExecution().Reconcile("startup", 100); err != nil {
		t.Fatal(err)
	}
	deps := rt.BizDeps()
	orders.InitBridgeOrderMgr(deps, nil)
	job := &strat.StratJob{Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "legacy"}}, Ins: &orm.Instrument{ID: 1, Symbol: "BTC"}, TimeFrame: "ws", Account: name}
	engine.Of(job).BindRuntimeState(rt.Strategies, rt.Core, rt.Clock)
	engine.Of(job).BindRuntimeMarket(rt.Market.Prices, rt.Clock)
	rt.Market.Prices.SetBarPriceAt(100, job.Ins, 100)

	// the dependencies the dashboard server needs on top of the order state
	uiDir := filepath.Join(dataDir, "uidist")
	if err := os.MkdirAll(uiDir, 0o755); err != nil {
		t.Fatal(err)
	}
	for file, content := range map[string]string{"index.html": "ok", "version.txt": core.UIVersion} {
		if err := os.WriteFile(filepath.Join(uiDir, file), []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// a run's robot gets the root's accounts reduced to its own, plus the whole api_server section
	deps.Config = config.NewSpecWithDirs(&config.Config{APIServer: apiCfg, Accounts: map[string]*config.AccountConfig{name: accounts[name]}}, dataDir, "")
	deps.DefaultAccount = name
	deps.Symbols = catalog.NewCatalogForVenue("multi-" + name)
	deps.Storage = storage.NewStorage(nil, false, "multi-"+name)
	deps.Catalog = datasource.NewDataSourceCatalog()
	deps.Market = rt.Market
	deps.Strategies = rt.Strategies
	bindTestMarket(deps, &apiExchangeStub{}, name)
	deps.Core.SetEnv(core.ParseEnv(env))
	deps.Core.SetBotRunning(true)
	deps.Data = rt.DataDeps()
	return &accountRuntime{name: name, deps: deps, manager: biz.GetOdMgr(rt.Trading, name), job: job, adapter: adapter}
}

// enter opens one order through the production order manager: the entry request of a strategy job.
func (a *accountRuntime) enter(t *testing.T, amount float64) {
	t.Helper()
	if err := engine.Of(a.job).SubmitEnter(&strat.EnterReq{Tag: "e2e", Amount: amount}); err != nil {
		t.Fatal(err)
	}
	rows, _, err := a.manager.ProcessOrders(a.job)
	if err != nil || len(rows) != 1 {
		t.Fatalf("%s entry rows = %v, err = %v", a.name, rows, err)
	}
}

type multiServer struct {
	t      *testing.T
	server *apiServer
	secret string
}

func (m *multiServer) call(method, path, user, account string, body any) (int, map[string]any) {
	m.t.Helper()
	var reader io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		reader = bytes.NewReader(raw)
	}
	req := httptest.NewRequest(method, path, reader)
	req.Header.Set("Content-Type", "application/json")
	if account != "" {
		req.Header.Set("X-Account", account)
	}
	if user != "" {
		req.Header.Set("X-Authorization", "Bearer "+m.token(user))
	}
	res, err := m.server.app.Test(req, -1)
	if err != nil {
		m.t.Fatal(err)
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	out := map[string]any{}
	_ = json.Unmarshal(raw, &out)
	return res.StatusCode, out
}

func (m *multiServer) token(user string) string {
	m.t.Helper()
	code, out := m.loginRaw(user)
	if code != http.StatusOK {
		m.t.Fatalf("login %s = %d %v", user, code, out)
	}
	return out["token"].(string)
}

func (m *multiServer) loginRaw(user string) (int, map[string]any) {
	m.t.Helper()
	raw, _ := json.Marshal(map[string]string{"username": user, "password": user + "-pwd"})
	req := httptest.NewRequest(http.MethodPost, "/api/login", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	res, err := m.server.app.Test(req, -1)
	if err != nil {
		m.t.Fatal(err)
	}
	defer res.Body.Close()
	body, _ := io.ReadAll(res.Body)
	out := map[string]any{}
	_ = json.Unmarshal(body, &out)
	return res.StatusCode, out
}

func freePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

func multiAccountFixture(t *testing.T, env string) (*multiServer, *accountRuntime, *accountRuntime, int) {
	t.Helper()
	m, alpha, beta, port := multiAccountServer(t, env, nil, false)
	return m, alpha, beta, port
}

// multiAccountServer builds the two account runtimes and the shared server; with deferBeta the second account is
// not attached yet (the caller attaches it later through attach). edit adjusts the api_server section.
func multiAccountServer(t *testing.T, env string, edit func(*config.APIServerConfig), deferBeta bool) (*multiServer, *accountRuntime, *accountRuntime, int) {
	t.Helper()
	port := freePort(t)
	apiCfg := &config.APIServerConfig{Enable: true, BindIPAddr: "127.0.0.1", Port: port, JWTSecretKey: "multi-secret", LoginGuard: config.LoginGuardConfig{MaxFailures: 1000},
		Users: []*config.UserConfig{
			{Username: "alice", Password: "alice-pwd", AccRoles: map[string]string{"alpha": "admin", "beta": "read"}},
			{Username: "bob", Password: "bob-pwd", AccRoles: map[string]string{"beta": "admin"}},
		}}
	if edit != nil {
		edit(apiCfg)
	}
	accounts := map[string]*config.AccountConfig{"alpha": {}, "beta": {}}
	root := &config.Config{Name: "multi", APIServer: apiCfg, Accounts: accounts}
	process := runtime.NewProcess()
	// Cleanups run last-in first-out and the first TempDir call registers the removal of every temp dir of the
	// test, so it comes before process.Close: the runtimes stop writing their ledgers before the removal.
	dataDir := t.TempDir() // the robots of one run share the data directory
	t.Cleanup(process.Close)
	alpha := newAccountRuntime(t, process, "alpha", env, dataDir, apiCfg, accounts)
	beta := newAccountRuntime(t, process, "beta", env, dataDir, apiCfg, accounts)
	server := NewServer(root)
	t.Cleanup(func() {
		server.Stop()
		server.Join()
	})
	m := &multiServer{t: t, server: server, secret: apiCfg.JWTSecretKey}
	m.attach(alpha)
	if !deferBeta {
		m.attach(beta)
	}
	return m, alpha, beta, port
}

func (m *multiServer) attach(a *accountRuntime) {
	m.t.Helper()
	att, err := m.server.Attach(nil, a.deps)
	if err != nil || att == nil {
		m.t.Fatalf("attach %s = %v, %v", a.name, att, err)
	}
}

// Two accounts of one run, paper (dry_run) and live (prod) envs: entry -> order -> dashboard read -> exit, every
// call routed by X-Account to the runtime of that account, and every login confined to the accounts it is granted.
func TestMultiAccountServerEntryReadExit(t *testing.T) {
	for _, env := range []string{"dry_run", "prod"} {
		t.Run(env, func(t *testing.T) {
			m, alpha, beta, _ := multiAccountFixture(t, env)
			if got := m.server.Accounts(); len(got) != 2 || got[0] != "alpha" || got[1] != "beta" {
				t.Fatalf("attached accounts = %v", got)
			}
			// the login lists the accounts the user is granted on, over every attached runtime
			code, out := m.loginRaw("alice")
			accounts, _ := out["accounts"].(map[string]any)
			if code != http.StatusOK || len(accounts) != 2 || accounts["alpha"] != "admin" || accounts["beta"] != "read" {
				t.Fatalf("alice login = %d %v", code, out)
			}
			if code, out = m.loginRaw("bob"); code != http.StatusOK || len(out["accounts"].(map[string]any)) != 1 {
				t.Fatalf("bob login = %d %v", code, out)
			}
			// entry: different sizes so the two accounts are told apart
			alpha.enter(t, 1)
			beta.enter(t, 2)
			lots := func(user, account string) []any {
				t.Helper()
				code, out := m.call(http.MethodGet, "/api/bot/exec_status", user, account, nil)
				if code != http.StatusOK {
					t.Fatalf("exec_status %s as %s = %d %v", account, user, code, out)
				}
				rows, _ := out["lots"].([]any)
				return rows
			}
			steps := func(rows []any) float64 {
				if len(rows) != 1 {
					t.Fatalf("lots = %v", rows)
				}
				row := rows[0].(map[string]any)
				for _, key := range []string{"signed_steps", "SignedSteps", "steps"} {
					if v, ok := row[key].(float64); ok {
						return v
					}
				}
				t.Fatalf("lot has no step count: %v", row)
				return 0
			}
			if a, b := steps(lots("alice", "alpha")), steps(lots("alice", "beta")); a != 10 || b != 20 {
				t.Fatalf("lot steps alpha=%v beta=%v, want 10 and 20", a, b)
			}
			// grants: bob has no grant on alpha; an unknown account is refused like a foreign one; no account named
			if code, _ := m.call(http.MethodGet, "/api/bot/exec_status", "bob", "alpha", nil); code != http.StatusForbidden {
				t.Fatalf("bob on alpha = %d", code)
			}
			if code, _ := m.call(http.MethodGet, "/api/bot/exec_status", "alice", "gamma", nil); code != http.StatusForbidden {
				t.Fatalf("unknown account = %d", code)
			}
			if code, _ := m.call(http.MethodGet, "/api/bot/exec_status", "alice", "", nil); code != http.StatusBadRequest {
				t.Fatalf("no account = %d", code)
			}
			if code, _ := m.call(http.MethodGet, "/api/bot/exec_status", "", "alpha", nil); code != http.StatusUnauthorized {
				t.Fatalf("no token = %d", code)
			}
			// a read role cannot close; the admin of beta closes beta only
			if code, _ := m.call(http.MethodPost, "/api/bot/exit_order", "alice", "beta", map[string]any{"order_id": "all"}); code != http.StatusForbidden {
				t.Fatalf("read role exit = %d", code)
			}
			if code, out := m.call(http.MethodPost, "/api/bot/exit_order", "bob", "beta", map[string]any{"order_id": "all"}); code != http.StatusOK || out["closeNum"] != float64(1) {
				t.Fatalf("beta exit = %d %v", code, out)
			}
			deadline := time.Now().Add(5 * time.Second)
			for len(lots("bob", "beta")) != 0 && time.Now().Before(deadline) {
				time.Sleep(20 * time.Millisecond)
				_ = beta.manager.UpdateByDataSeries(nil, nil)
			}
			if rows := lots("bob", "beta"); len(rows) != 0 {
				t.Fatalf("beta still holds lots after its exit: %v", rows)
			}
			if a := steps(lots("alice", "alpha")); a != 10 {
				t.Fatalf("closing beta changed alpha: steps %v", a)
			}
			if code, out := m.call(http.MethodPost, "/api/bot/exit_order", "alice", "alpha", map[string]any{"order_id": "all"}); code != http.StatusOK || out["closeNum"] != float64(1) {
				t.Fatalf("alpha exit = %d %v", code, out)
			}
		})
	}
}

// The dashboard WebSocket is dispatched like an HTTP route: the browser's account travels as a sub-protocol, and
// the socket serves the runtime of that account over the one listening port.
func TestMultiAccountDashboardWebSocketFollowsAccount(t *testing.T) {
	m, _, _, port := multiAccountFixture(t, "dry_run")
	token := m.token("alice")
	deadline := time.Now().Add(5 * time.Second)
	for {
		conn, err := net.DialTimeout("tcp", "127.0.0.1:"+strconv.Itoa(port), 100*time.Millisecond)
		if err == nil {
			conn.Close()
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("server never listened: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	dial := func(account string) (*websocket.Conn, *http.Response, error) {
		protocols := []string{dashboard.DashboardProtocol, "bearer." + token, "account." + base64.RawURLEncoding.EncodeToString([]byte(account))}
		d := websocket.Dialer{Subprotocols: protocols, HandshakeTimeout: 5 * time.Second}
		return d.DialContext(context.Background(), "ws://127.0.0.1:"+strconv.Itoa(port)+"/api/bot/ws?topics=orders", nil)
	}
	for _, account := range []string{"alpha", "beta"} {
		conn, _, err := dial(account)
		if err != nil {
			t.Fatalf("dial %s: %v", account, err)
		}
		_ = conn.SetReadDeadline(time.Now().Add(5 * time.Second))
		if _, frame, err := conn.ReadMessage(); err != nil || len(frame) == 0 {
			t.Fatalf("%s: first frame = %q, %v", account, frame, err)
		}
		conn.Close()
	}
	if conn, res, err := dial("gamma"); err == nil {
		conn.Close()
		t.Fatal("a foreign account opened the socket")
	} else if res == nil || res.StatusCode != http.StatusForbidden {
		t.Fatalf("foreign account = %v %v", res, err)
	}
}

// One gateway link announces every account of the process; an account that attaches after the link is online is
// announced by a reconnect; each account's reads are answered by its own runtime.
func TestMultiAccountGatewayLinkAnnouncesEveryAccount(t *testing.T) {
	lg := startLinkGatewayFor(t, nil, "alpha", "beta")
	t.Setenv(linkEnv, lg.nodeToken)
	m, _, beta, _ := multiAccountServer(t, "dry_run", func(cfg *config.APIServerConfig) {
		cfg.MCP.GatewayLink = &config.GatewayLinkConfig{Enable: true, URL: lg.srv.URL, NodeID: "robot", Label: "Robot One", TokenEnv: linkEnv,
			DashboardURL: "https://bot.example.net"}
	}, true)
	session := lg.client(t)
	lg.online(t, session, true)
	read := func(account string) bool {
		out, failed := linkCall(t, session, "get_risk_summary", map[string]any{"node": "robot", "account": account})
		data, _ := out["data"].(map[string]any)
		return !failed && data["node"] == "robot"
	}
	if !read("alpha") {
		t.Fatal("alpha read failed through the link")
	}
	m.attach(beta)
	deadline := time.Now().Add(15 * time.Second)
	for !read("beta") {
		if time.Now().After(deadline) {
			t.Fatal("the account attached after the link came online was never announced")
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !read("alpha") {
		t.Fatal("alpha read failed after the reconnect")
	}
	if read("gamma") {
		t.Fatal("an account the process does not run was served")
	}
}

// Every account keeps an approval journal of its own below the shared data directory.
func TestMultiAccountApprovalsAreIsolatedPerAccount(t *testing.T) {
	approvals := func(cfg *config.APIServerConfig) { cfg.MCP = liveApprovalTestConfig(); cfg.MCP.AllowRealAccount = true }
	t.Run("paper", func(t *testing.T) {
		m, alpha, beta, _ := multiAccountServer(t, "dry_run", approvals, false)
		for _, a := range []*accountRuntime{alpha, beta} {
			svc := m.server.members[a.name].handlers.Approvals
			if svc == nil {
				t.Fatalf("%s: approvals did not start in a paper run", a.name)
			}
			dir := filepath.Join(a.deps.Config.DataDir(), "approvals", a.name)
			if _, err := os.Stat(filepath.Join(dir, "live-approvals.sqlite")); err != nil {
				t.Fatalf("%s: no journal of its own: %v", a.name, err)
			}
		}
		if _, err := os.Stat(filepath.Join(alpha.deps.Config.DataDir(), "live-approvals.sqlite")); err == nil {
			t.Fatal("a journal was opened in the shared data directory")
		}
	})
}

// A real (prod) run with two tradable accounts keeps approvals on for each account: every account's runtime holds
// its own service and journal and loads only its own rules; a pending approval of one account is invisible to the
// other, and approving it dispatches on that account only.
func TestMultiAccountRealApprovalsArePerAccount(t *testing.T) {
	cfg := realApprovalConfig()
	rule := func(account string) config.LiveMCPApprovalRule {
		r := cfg.Approvals.Rules[0]
		r.Account = account
		return r
	}
	cfg.Approvals.Rules = []config.LiveMCPApprovalRule{rule("alpha"), rule("beta")}
	m, alpha, beta, _ := multiAccountServer(t, "prod", func(c *config.APIServerConfig) {
		c.MCP = cfg
		c.Users = append(c.Users,
			&config.UserConfig{Username: "trader", Password: "trader-pwd", MCPLevel: "trade", AccRoles: map[string]string{"alpha": "guest", "beta": "guest"}},
			&config.UserConfig{Username: "approver", Password: "approver-pwd", AccRoles: map[string]string{"alpha": "admin", "beta": "admin"}})
	}, false)
	for _, a := range []*accountRuntime{alpha, beta} {
		svc := m.server.members[a.name].handlers.Approvals
		if svc == nil || !svc.Real || svc.RealAccount != a.name || !m.server.members[a.name].handlers.ApprovalEnvOK() {
			t.Fatalf("%s: real approvals are not on for the account: %+v", a.name, svc)
		}
		if _, err := os.Stat(filepath.Join(a.deps.Config.DataDir(), "approvals", a.name, "live-approvals.sqlite")); err != nil {
			t.Fatalf("%s: no journal of its own: %v", a.name, err)
		}
	}
	request := func(account string) string {
		t.Helper()
		client := protocol.NewClient(&protocol.Implementation{Name: "multi-approvals"}, nil)
		session, err := client.Connect(t.Context(), &protocol.StreamableClientTransport{Endpoint: "http://localhost" + mcp.HTTPPath,
			HTTPClient: &http.Client{Transport: liveMCPTestTransport{app: m.server.app, token: m.token("trader"), account: account, client: "multi"}}}, nil)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = session.Close() })
		_, failed, raw := callLiveMCP(t, t.Context(), session, "set_trading_switch", map[string]any{"idempotency_key": "pause-" + account, "enabled": false, "disable_hours": 2})
		if failed {
			t.Fatalf("%s: %s", account, raw)
		}
		result := liveApprovalJSON(t, []byte(raw))
		data, _ := result["data"].(map[string]any)
		id, _ := data["approval_id"].(string)
		if id == "" || data["account"] != account {
			t.Fatalf("%s: receipt = %s", account, raw)
		}
		return id
	}
	status := func(account, id string) string {
		code, out := m.call(http.MethodGet, "/api/bot/approval?id="+id, "approver", account, nil)
		if code != http.StatusOK {
			return strconv.Itoa(code)
		}
		s, _ := out["status"].(string)
		return s
	}
	alphaID, betaID := request("alpha"), request("beta")
	if status("alpha", alphaID) != "pending" || status("beta", betaID) != "pending" {
		t.Fatal("both approvals must be pending")
	}
	// each account's service knows only its own approval
	if got := status("beta", alphaID); got == "pending" {
		t.Fatalf("beta sees alpha's approval: %s", got)
	}
	if got := status("alpha", betaID); got == "pending" {
		t.Fatalf("alpha sees beta's approval: %s", got)
	}
	// approving alpha's approval on beta's route cannot release it; on its own route it dispatches on alpha only
	if code, _ := m.call(http.MethodPost, "/api/bot/approval/approve", "approver", "beta", map[string]any{"id": alphaID, "password": "approver-pwd"}); code == http.StatusOK || code == http.StatusAccepted {
		t.Fatalf("beta's route approved alpha's approval: %d", code)
	}
	if code, out := m.call(http.MethodPost, "/api/bot/approval/approve", "approver", "alpha", map[string]any{"id": alphaID, "password": "approver-pwd"}); code != http.StatusOK && code != http.StatusAccepted {
		t.Fatalf("approve alpha = %d %v", code, out)
	}
	deadline := time.Now().Add(10 * time.Second)
	for status("alpha", alphaID) != "succeeded" {
		if time.Now().After(deadline) {
			t.Fatalf("alpha approval never completed: %s", status("alpha", alphaID))
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := status("beta", betaID); got != "pending" {
		t.Fatalf("approving alpha released beta's approval: %s", got)
	}
	if a, b := m.server.members["alpha"].handlers.Remote.EntryPauseUntil("alpha"), m.server.members["beta"].handlers.Remote.EntryPauseUntil("beta"); a <= 0 || b != 0 {
		t.Fatalf("entry pause after approving alpha: alpha=%d beta=%d", a, b)
	}
}

// The gateway read endpoint is one route for the process: the account header picks the reader, a subject is
// confined to the accounts it is granted on, and a bad credential is refused before the account is looked at.
func TestMultiAccountGatewayReadSelectsReaderByAccount(t *testing.T) {
	t.Setenv("BANBOT_GATEWAY_NODE_TEST_TOKEN", gatewayTestSecret)
	m, _, _, _ := multiAccountServer(t, "dry_run", func(cfg *config.APIServerConfig) {
		cfg.MCP.GatewayRead = &config.GatewayReadConfig{TokenEnv: "BANBOT_GATEWAY_NODE_TEST_TOKEN",
			Grants: map[string][]string{"alpha-reader": {"alpha"}, "both-reader": {"alpha", "beta"}}}
	}, false)
	status := func(token, subject, account string) int {
		req := gatewayTestRequest(gateway.NodeReadPath, token, subject, account, gatewayRiskRequest)
		resp, err := m.server.app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}
	for _, c := range []struct {
		token, subject, account string
		want                    int
	}{
		{gatewayTestSecret, "alpha-reader", "alpha", 200},
		{gatewayTestSecret, "alpha-reader", "beta", 403},
		{gatewayTestSecret, "both-reader", "beta", 200},
		{gatewayTestSecret, "both-reader", "gamma", 403},
		{"wrong-token", "both-reader", "beta", 401},
		{"wrong-token", "both-reader", "gamma", 401},
	} {
		if got := status(c.token, c.subject, c.account); got != c.want {
			t.Errorf("%s as %s on %s = %d, want %d", c.token, c.subject, c.account, got, c.want)
		}
	}
}

// POST /api/strat_call gathers the strategy's jobs from the runtime of each account the token is granted on, hands
// them to OnPostApi in one call, and then processes the orders of each account on that account's own manager.
func TestMultiAccountStratCallGathersJobsPerRuntime(t *testing.T) {
	m, alpha, beta, _ := multiAccountServer(t, "dry_run", func(cfg *config.APIServerConfig) {
		cfg.Users = append(cfg.Users, &config.UserConfig{Username: "carol", Password: "carol-pwd",
			AccRoles: map[string]string{"alpha": "trade", "beta": "admin"}})
	}, false)
	var got map[string]map[string]*strat.StratJob
	var caller *strat.ApiCaller
	for _, a := range []*accountRuntime{alpha, beta} {
		a.job.Strat.OnPostApi = func(c *strat.ApiCaller, _ map[string]interface{}, jobs map[string]map[string]*strat.StratJob) error {
			caller, got = c, jobs
			return nil
		}
		a.deps.Strategies.SetJobMap(a.name, strat.Key(a.job.Ins, a.job.TimeFrame), map[string]*strat.StratJob{"legacy": a.job})
	}
	req := httptest.NewRequest(http.MethodPost, "/api/strat_call", bytes.NewReader([]byte(`{"token":"carol-pwd","strategy":"legacy"}`)))
	res, err := m.server.app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		t.Fatalf("strat_call = %d", res.StatusCode)
	}
	if len(got) != 2 || caller == nil || caller.User != "carol" || caller.Roles["alpha"] != "trade" || caller.Roles["beta"] != "admin" {
		t.Fatalf("callback saw jobs %v for %+v", got, caller)
	}
	for _, a := range []*accountRuntime{alpha, beta} {
		var seen *strat.StratJob
		for _, job := range got[a.name] {
			seen = job
		}
		if seen != a.job {
			t.Fatalf("account %s was handed the job of another runtime", a.name)
		}
	}
}

// The position-mode routes go through the per-account dispatcher: the read answers for the account named, and the
// switch keeps its admin role check on that account.
func TestMultiAccountPositionModeRoutesFollowTheAccount(t *testing.T) {
	m, _, _, _ := multiAccountFixture(t, "prod")
	for _, account := range []string{"alpha", "beta"} {
		code, out := m.call(http.MethodGet, "/api/bot/position_mode", "alice", account, nil)
		if code == http.StatusNotFound || code == http.StatusForbidden || code == http.StatusUnauthorized {
			t.Fatalf("read on %s = %d %v", account, code, out)
		}
		if got, _ := out["account"].(string); code == http.StatusOK && got != account {
			t.Fatalf("read on %s answered for %q", account, got)
		}
	}
	body := map[string]any{"mode": "hedge"}
	// alice is a reader on beta and bob has no grant on alpha: the switch is refused before it reaches the exchange
	if code, _ := m.call(http.MethodPost, "/api/bot/position_mode", "alice", "beta", body); code != http.StatusForbidden {
		t.Fatalf("read role switching beta = %d", code)
	}
	if code, _ := m.call(http.MethodPost, "/api/bot/position_mode", "bob", "alpha", body); code != http.StatusForbidden {
		t.Fatalf("bob switching alpha = %d", code)
	}
	// the admin of the account passes the role check (the stub exchange then answers, never 403 for the role)
	if code, out := m.call(http.MethodPost, "/api/bot/position_mode", "bob", "beta", body); code == http.StatusForbidden || code == http.StatusNotFound || code == http.StatusUnauthorized {
		t.Fatalf("admin switching its own account = %d %v", code, out)
	}
}
