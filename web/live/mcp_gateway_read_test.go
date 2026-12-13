package live

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/core"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/live/gwlink"
	"github.com/banbox/banbot/web/live/portfolio"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/gofiber/fiber/v2"
)

const gatewayTestSecret = "Grh7TD2yDxwIS-FLvfXZSAWqHfERk3M1"

const gatewayRiskRequest = `{"name":"get_risk_summary","arguments":{}}`

func gatewayTestConfig(t *testing.T) config.GatewayReadConfig {
	t.Helper()
	t.Setenv("BANBOT_GATEWAY_NODE_TEST_TOKEN", gatewayTestSecret)
	return config.GatewayReadConfig{
		TokenEnv: "BANBOT_GATEWAY_NODE_TEST_TOKEN",
		Grants:   map[string][]string{"gateway-reader": {"acc"}, "other-reader": {"other"}, "both-reader": {"acc", "other"}},
	}
}

func gatewayTestRequest(path, token, subject, account, body string) *http.Request {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	req.Header.Set(gateway.SubjectHeader, subject)
	req.Header.Set(gateway.AccountHeader, account)
	return req
}

func TestGatewayReadUsesUpstreamDeadline(t *testing.T) {
	app, h := liveMCPTestApp(t, config.LiveMCPConfig{})
	h.Deps.DefaultAccount = "acc"
	if err := gwlink.RegisterGatewayReadAPI(app, h.Deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	// get_bot_info samples CPU over a full second without a deadline.
	req := gatewayTestRequest(gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc",
		`{"name":"get_bot_info","arguments":{}}`)
	req.Header.Set(gateway.DeadlineHeader, time.Now().Add(100*time.Millisecond).UTC().Format(time.RFC3339Nano))
	resp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result mcp.Result
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || result.Error == nil || result.Error.Stage != "timeout" || result.Data != nil {
		t.Fatalf("status=%d result=%+v", resp.StatusCode, result)
	}
}

func TestGatewayReadAPIEnforcesCredentialSubjectAccountAndTools(t *testing.T) {
	app, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	h.Deps.DefaultAccount = "acc"
	if err := gwlink.RegisterGatewayReadAPI(app, h.Deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	legacy := liveMCPToken(t, "trader")
	for _, tc := range []struct {
		name, path, token, subject, account, body string
		headers                                   http.Header
		status                                    int
		want                                      string
	}{
		{"allowed", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", gatewayRiskRequest, nil, 200, `"data":`},
		{"probe allowed", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", gatewayRiskRequest, http.Header{gateway.AuthorizeOnlyHeader: {"1"}}, 204, ""},
		{"probe wrong credential", gateway.NodeReadPath, legacy, "gateway-reader", "acc", gatewayRiskRequest, http.Header{gateway.AuthorizeOnlyHeader: {"1"}}, 401, "unauthorized"},
		{"probe wrong principal", gateway.NodeReadPath, gatewayTestSecret, "reader", "acc", gatewayRiskRequest, http.Header{gateway.AuthorizeOnlyHeader: {"1"}}, 403, "account unavailable"},
		{"probe wrong account", gateway.NodeReadPath, gatewayTestSecret, "both-reader", "other", gatewayRiskRequest, http.Header{gateway.AuthorizeOnlyHeader: {"1"}}, 403, "account unavailable"},
		{"probe write rejected", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"close_all_orders","arguments":{}}`, http.Header{gateway.AuthorizeOnlyHeader: {"1"}}, 403, "tool is unavailable"},
		{"no token", gateway.NodeReadPath, "", "gateway-reader", "acc", gatewayRiskRequest, nil, 401, "unauthorized"},
		{"legacy JWT", gateway.NodeReadPath, legacy, "gateway-reader", "acc", gatewayRiskRequest, nil, 401, "unauthorized"},
		{"legacy header", gateway.NodeReadPath, "", "gateway-reader", "acc", gatewayRiskRequest, http.Header{"X-Authorization": {"Bearer " + legacy}}, 401, "unauthorized"},
		{"legacy MCP", mcp.HTTPPath, gatewayTestSecret, "gateway-reader", "acc", gatewayRiskRequest, http.Header{"X-Authorization": {"Bearer " + gatewayTestSecret}}, 401, ""},
		{"ungranted subject", gateway.NodeReadPath, gatewayTestSecret, "reader", "acc", gatewayRiskRequest, nil, 403, "account unavailable"},
		{"wrong grant", gateway.NodeReadPath, gatewayTestSecret, "other-reader", "acc", gatewayRiskRequest, nil, 403, "account unavailable"},
		{"runtime binding", gateway.NodeReadPath, gatewayTestSecret, "both-reader", "other", gatewayRiskRequest, nil, 403, "account unavailable"},
		{"missing account", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "", gatewayRiskRequest, nil, 403, "account unavailable"},
		{"duplicate subject", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", gatewayRiskRequest, http.Header{gateway.SubjectHeader: {"gateway-reader"}}, 403, "account unavailable"},
		{"origin", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", gatewayRiskRequest, http.Header{"Origin": {"https://private-origin.example"}}, 403, "origin is not allowed"},
		{"empty origin", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", gatewayRiskRequest, http.Header{"Origin": {""}}, 403, "origin is not allowed"},
		{"write rejected", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"close_all_orders","arguments":{}}`, nil, 403, "tool is unavailable"},
		{"config rejected", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"get_config","arguments":{}}`, nil, 403, "tool is unavailable"},
		{"arguments object required", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"get_risk_summary","arguments":null}`, nil, 400, "invalid request"},
		{"schema error", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"get_risk_summary","arguments":{"private-input":"private-value"}}`, nil, 200, "invalid arguments"},
		{"long performance window", gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"get_performance","arguments":{"group_by":"day","start_ms":1,"end_ms":2678400002}}`, nil, 200, "invalid arguments"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := gatewayTestRequest(tc.path, tc.token, tc.subject, tc.account, tc.body)
			for key, values := range tc.headers {
				for _, value := range values {
					req.Header.Add(key, value)
				}
			}
			resp, err := app.Test(req, -1)
			if err != nil {
				t.Fatal(err)
			}
			defer resp.Body.Close()
			body, err := io.ReadAll(resp.Body)
			if err != nil {
				t.Fatal(err)
			}
			if resp.StatusCode != tc.status || !strings.Contains(string(body), tc.want) {
				t.Fatalf("status %d, body %s; want %d and %q", resp.StatusCode, body, tc.status, tc.want)
			}
			if tc.status == 204 && (len(body) != 0 || resp.Header.Get(gateway.AuthorizeOnlyHeader) != "1" ||
				resp.Header.Get("Cache-Control") != "no-store") {
				t.Fatalf("unexpected authorization confirmation: %v %s", resp.Header, body)
			}
			if tc.path == gateway.NodeReadPath && tc.want != `"data":` && tc.status != 204 {
				var result mcp.Result
				if err := json.Unmarshal(body, &result); err != nil || result.Error == nil {
					t.Fatalf("missing structured node error: %s (%v)", body, err)
				}
				wantCode := mcp.CodeForbidden
				if tc.status == 400 || tc.status == 200 {
					wantCode = mcp.CodeInvalidArgument
				}
				if result.Error.Code != wantCode || result.Error.Retryable || tc.status == 200 && result.RequestID == "" {
					t.Fatalf("unexpected node error: %+v", result)
				}
			}
			for _, private := range []string{gatewayTestSecret, legacy, "private-input", "private-value", "private-origin"} {
				if strings.Contains(string(body), private) {
					t.Fatalf("response disclosed private input: %s", body)
				}
			}
		})
	}
}

func TestGatewayReadAPIWalletAndStrategyScope(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Core.SetMode(core.ModeLive)
	deps.Core.SetEnv(core.EnvProd)
	bindTestMarket(deps, &apiExchangeStub{}, "acc") // FetchBalance would fail via the embedded nil exchange.
	deps.Trading.Wallet("acc").Items["USDT"] = &acct.ItemWallet{Coin: "USDT", Available: 17}
	deps.Strategies = engine.NewState()
	if deps.Symbols == nil {
		deps.Symbols = catalog.NewCatalogForVenue("test")
	}
	deps.Strategies.SetVersion("account-strategy", 1)
	deps.Strategies.SetVersion("other-account-strategy", 2)
	deps.Strategies.SetJobMap("acc", testJobKey(deps.Symbols, "test", "BTC", "1m"), map[string]*strat.StratJob{"account-strategy": {}})
	deps.Strategies.SetJobMap("acc", testJobKey(deps.Symbols, "test", "BTC", "5m"), map[string]*strat.StratJob{"account-strategy": {}})
	deps.Strategies.SetJobMap("other", testJobKey(deps.Symbols, "test", "ETH", "1m"), map[string]*strat.StratJob{"other-account-strategy": {}})
	open, lock := deps.Orders.GetOpenODs("acc")
	lock.Lock()
	for i, tf := range []string{"1m", "1m", "5m", "15m"} {
		open[int64(i)] = &ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: "BTC", Timeframe: tf, Strategy: "account-strategy"}}
	}
	open[4] = &ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: "BTC", Timeframe: "1m", Strategy: "other-account-strategy"}}
	lock.Unlock()
	app := fiber.New()
	if err := gwlink.RegisterGatewayReadAPI(app, deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	for tool, want := range map[string]string{"get_balance": `"free":17`, "list_strat_jobs": `"strats":{"account-strategy":1}`} {
		req := gatewayTestRequest(gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"`+tool+`","arguments":{}}`)
		resp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || !strings.Contains(string(body), want) || strings.Contains(string(body), "other-account-strategy") {
			t.Fatalf("%s returned %d %s (%v)", tool, resp.StatusCode, body, err)
		}
		if tool == "list_strat_jobs" {
			var result struct {
				Data struct {
					Jobs []struct {
						TF    string `json:"tf"`
						OdNum int    `json:"odNum"`
					} `json:"jobs"`
				} `json:"data"`
			}
			if err := json.Unmarshal(body, &result); err != nil || len(result.Data.Jobs) != 2 {
				t.Fatalf("unexpected jobs: %s (%v)", body, err)
			}
			for _, job := range result.Data.Jobs {
				if job.OdNum != map[string]int{"1m": 2, "5m": 1}[job.TF] || job.OdNum == 0 {
					t.Fatalf("unexpected job count: %+v", job)
				}
			}
		}
	}
}

func TestGatewayPerformanceRowLimit(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Orders.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	deps.Orders.SetTask("acc", &ormo.BotTask{ID: 1})
	_, db, err := deps.Orders.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()

	addOrders := func(taskID, count int, symbol string) {
		t.Helper()
		if _, err := db.ExecContext(t.Context(), `
			WITH RECURSIVE orders(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM orders WHERE n < ?)
			INSERT INTO iorder (task_id,symbol,sid,timeframe,short,status,enter_tag,stop,init_price,quote_cost,exit_tag,leverage,enter_at,exit_at,strategy,stg_ver,max_pft_rate,max_draw_down,profit_rate,profit,info)
			SELECT ?,?,1,'1m',0,?,'signal',0,100,100,'target',1,1000,2000,'demo',1,0,0,0.1,10,'' FROM orders`,
			count, taskID, symbol, ormo.InOutStatusFullExit); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(t.Context(), `
			INSERT INTO exorder (task_id,inout_id,symbol,enter,order_type,order_id,side,create_at,price,average,amount,filled,status,fee,fee_quote,fee_type,update_at)
			SELECT task_id,id,symbol,is_entry,'market','',CASE WHEN is_entry THEN 'buy' ELSE 'sell' END,
				CASE WHEN is_entry THEN enter_at ELSE exit_at END,100,100,1,1,0,0,0,'',0
			FROM iorder CROSS JOIN (SELECT 1 AS is_entry UNION ALL SELECT 0)
			WHERE task_id=? AND symbol=?`, taskID, symbol); err != nil {
			t.Fatal(err)
		}
	}
	addOrders(1, gateway.MaxPerformanceRows, "BTC")
	addOrders(2, 1, "BTC")
	app := fiber.New()
	if err := gwlink.RegisterGatewayReadAPI(app, deps, gatewayTestConfig(t), gwlink.WithReadTimeout(2*time.Minute)); err != nil {
		t.Fatal(err)
	}

	type performanceResult struct {
		Data  *struct{ Items, Enters, Exits []portfolio.GroupItem }
		Error *mcp.ToolError
	}
	read := func(pairs string) performanceResult {
		t.Helper()
		body := fmt.Sprintf(`{"name":"get_performance","arguments":{"group_by":"symbol","start_ms":1000,"end_ms":3000,"pairs":%s}}`, pairs)
		req := gatewayTestRequest(gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", body)
		resp, err := app.Test(req, 120000)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		var result performanceResult
		if err := json.NewDecoder(resp.Body).Decode(&result); err != nil || resp.StatusCode != http.StatusOK {
			t.Fatalf("status %d result %+v, decode error %v", resp.StatusCode, result, err)
		}
		return result
	}
	assertComplete := func(result performanceResult) {
		t.Helper()
		if result.Error != nil || result.Data == nil {
			t.Fatalf("expected complete performance: %+v", result.Error)
		}
		for _, groups := range [][]portfolio.GroupItem{result.Data.Items, result.Data.Enters, result.Data.Exits} {
			if len(groups) != 1 || groups[0].CloseNum != gateway.MaxPerformanceRows || groups[0].WinNum != gateway.MaxPerformanceRows ||
				groups[0].ProfitSum != gateway.MaxPerformanceRows*10 || groups[0].TotalCost != gateway.MaxPerformanceRows*100 {
				t.Fatalf("unexpected performance groups: %+v", groups)
			}
		}
	}
	assertComplete(read("[]"))
	addOrders(1, 1, "ETH")
	assertOverLimit := func(result performanceResult) {
		t.Helper()
		if result.Data != nil || result.Error == nil || result.Error.Stage != "read_limit" ||
			result.Error.Code != mcp.CodeInvalidArgument || result.Error.Retryable || !strings.Contains(result.Error.Reason, "narrow") {
			t.Fatalf("expected a row limit error without data: %+v", result)
		}
	}
	assertOverLimit(read("[]"))
	assertComplete(read(`["BTC"]`))
	if _, err := db.ExecContext(t.Context(), `
		INSERT INTO exorder (task_id,inout_id,symbol,enter,order_type,order_id,side,create_at,price,average,amount,filled,status,fee,fee_quote,fee_type,update_at)
		SELECT task_id,inout_id,symbol,enter,order_type,order_id,side,create_at,price,average,amount,filled,status,fee,fee_quote,fee_type,update_at
		FROM exorder WHERE task_id=1 AND symbol='BTC' LIMIT 1`); err != nil {
		t.Fatal(err)
	}
	assertOverLimit(read(`["BTC"]`))
}

func TestGatewayReadAPICanceledRequestReturnsNoData(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	app := fiber.New()
	app.Use(func(c *fiber.Ctx) error {
		ctx, cancel := context.WithCancel(c.UserContext())
		cancel()
		c.SetUserContext(ctx)
		return c.Next()
	})
	if err := gwlink.RegisterGatewayReadAPI(app, deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	req := gatewayTestRequest(gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"get_bot_info","arguments":{}}`)
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result mcp.Result
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusOK || result.Data != nil || result.Error == nil ||
		result.Error.Stage != "timeout" || !result.Error.Retryable {
		t.Fatalf("expected interruption without data, got status %d result %+v", resp.StatusCode, result)
	}
}

type gatewayTestHub struct {
	account.HubPort // Any quote or command call will fail the test request.
	started         chan<- struct{}
	release         <-chan struct{}
	snapshot        ledger.AccountSnapshot
}

func TestGatewayReadAPIRejectsMismatchedLedgerAccount(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{
		Account: ledger.AccountKey{VenueSessionIdentity: "venue", Account: "other", SettlementDomain: "USDT"},
		Client:  &gatewayTestHub{},
	}
	app := fiber.New()
	if err := gwlink.RegisterGatewayReadAPI(app, deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	req := gatewayTestRequest(gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", gatewayRiskRequest)
	resp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var result mcp.Result
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		t.Fatal(err)
	}
	if resp.StatusCode != http.StatusForbidden || result.Error == nil || result.Error.Code != mcp.CodeForbidden || result.Data != nil {
		t.Fatalf("status %d result %+v", resp.StatusCode, result)
	}
}

func (h *gatewayTestHub) Snapshot(context.Context, ledger.AccountKey) (ledger.AccountSnapshot, error) {
	if h.release != nil {
		h.started <- struct{}{}
		<-h.release
	}
	return h.snapshot, nil
}

func TestGatewayReadAPIExecutionStatusAndRiskUseLedgerWithoutQuotes(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Strategies = engine.NewState()
	instrument := ledger.Instrument{ID: "BTC", QuantityStep: dnum.NewFromInt(1), ContractSize: dnum.NewFromInt(1)}
	position := ledger.VirtualLot{Instrument: instrument, SignedSteps: 2}
	hub := &gatewayTestHub{snapshot: ledger.AccountSnapshot{ActualPositions: []ledger.VirtualLot{position}}}
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Client: hub, Account: ledger.AccountKey{
		VenueSessionIdentity: "venue", Account: "acc", SettlementDomain: "USDT",
	}}
	app := fiber.New()
	if err := gwlink.RegisterGatewayReadAPI(app, deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	for tool, want := range map[string]string{
		"get_exec_status": `"mode":"hub"`, "get_risk_summary": `"gross_exposure":null`,
	} {
		req := gatewayTestRequest(gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"`+tool+`","arguments":{}}`)
		resp, err := app.Test(req, -1)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || !strings.Contains(string(body), want) {
			t.Fatalf("%s returned %d %s (%v)", tool, resp.StatusCode, body, err)
		}
	}
}

func TestGatewayReadAPIConcurrentLimit(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Strategies = engine.NewState()
	started, release := make(chan struct{}, 4), make(chan struct{})
	hub := &gatewayTestHub{
		started: started, release: release,
		snapshot: ledger.AccountSnapshot{AccountSettledCash: dnum.NewFromInt(21)},
	}
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Client: hub, Account: ledger.AccountKey{
		VenueSessionIdentity: "venue", Account: "acc", SettlementDomain: "USDT",
	}}
	app := fiber.New()
	if err := gwlink.RegisterGatewayReadAPI(app, deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	read := func(token string) (int, string) {
		req := gatewayTestRequest(gateway.NodeReadPath, token, "gateway-reader", "acc", `{"name":"get_balance","arguments":{}}`)
		resp, err := app.Test(req, 120000)
		if err != nil {
			return 0, err.Error()
		}
		defer resp.Body.Close()
		raw, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, string(raw)
	}
	results := make(chan string, 4)
	for range 4 {
		go func() {
			_, body := read(gatewayTestSecret)
			results <- body
		}()
	}
	defer func() {
		if release != nil {
			close(release)
		}
	}()
	deadline := time.After(3 * time.Second)
	for range 4 {
		select {
		case <-started:
		case <-deadline:
			t.Fatal("the first four reads did not reach the ledger")
		}
	}
	if status, _ := read(gatewayTestSecret); status != 429 {
		t.Fatalf("saturated read returned %d, want 429", status)
	}
	if status, _ := read(""); status != 401 {
		t.Fatalf("unauthenticated saturated read returned %d, want 401", status)
	}
	close(release)
	release = nil
	for range 4 {
		if body := <-results; !strings.Contains(body, `"free":21`) {
			t.Fatalf("admitted read returned %s", body)
		}
	}
	if status, body := read(gatewayTestSecret); status != 200 || !strings.Contains(body, `"free":21`) {
		t.Fatalf("read after completion returned %d %s", status, body)
	}
}
