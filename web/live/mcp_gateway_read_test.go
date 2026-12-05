package live

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/mcp/gateway"
	"github.com/gofiber/fiber/v2"
	"github.com/shopspring/decimal"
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

func TestGatewayReadAPIEnforcesCredentialSubjectAccountAndTools(t *testing.T) {
	app, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	h.deps.DefaultAccount = "acc"
	if err := RegisterGatewayReadAPI(app, *h.deps, gatewayTestConfig(t)); err != nil {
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
			resp, err := app.Test(req)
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
	deps.DefaultAccount, deps.Core.EnvReal = "acc", true
	deps.Exchange = &apiExchangeStub{} // FetchBalance would fail via the embedded nil exchange.
	deps.Trading.Wallet("acc").Items["USDT"] = &biz.ItemWallet{Coin: "USDT", Available: 17}
	deps.Strategies = strat.NewState()
	deps.Strategies.SetVersion("account-strategy", 1)
	deps.Strategies.SetVersion("other-account-strategy", 2)
	deps.Strategies.SetJobMap("acc", "BTC_1m", map[string]*strat.StratJob{"account-strategy": {}})
	deps.Strategies.SetJobMap("other", "ETH_1m", map[string]*strat.StratJob{"other-account-strategy": {}})
	app := fiber.New()
	if err := RegisterGatewayReadAPI(app, *deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	for tool, want := range map[string]string{"get_balance": `"free":17`, "list_strat_jobs": `"strats":{"account-strategy":1}`} {
		req := gatewayTestRequest(gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"`+tool+`","arguments":{}}`)
		resp, err := app.Test(req)
		if err != nil {
			t.Fatal(err)
		}
		body, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || resp.StatusCode != 200 || !strings.Contains(string(body), want) || strings.Contains(string(body), "other-account-strategy") {
			t.Fatalf("%s returned %d %s (%v)", tool, resp.StatusCode, body, err)
		}
	}
}

type gatewayTestHub struct {
	execution.HubPort // Any quote or command call will fail the test request.
	started           chan<- struct{}
	release           <-chan struct{}
	snapshot          execution.AccountSnapshot
}

func TestGatewayReadAPIRejectsMismatchedLedgerAccount(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{
		Account: execution.AccountKey{VenueSessionIdentity: "venue", Account: "other", SettlementDomain: "USDT"},
		Client:  &gatewayTestHub{},
	}
	app := fiber.New()
	if err := RegisterGatewayReadAPI(app, *deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	req := gatewayTestRequest(gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", gatewayRiskRequest)
	resp, err := app.Test(req)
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

func (h *gatewayTestHub) Snapshot(context.Context, execution.AccountKey) (execution.AccountSnapshot, error) {
	if h.release != nil {
		h.started <- struct{}{}
		<-h.release
	}
	return h.snapshot, nil
}

func TestGatewayReadAPIExecutionStatusAndRiskUseLedgerWithoutQuotes(t *testing.T) {
	deps := testHandlerDeps(t)
	deps.DefaultAccount = "acc"
	deps.Strategies = strat.NewState()
	instrument := execution.Instrument{ID: "BTC", QuantityStep: decimal.NewFromInt(1), ContractSize: decimal.NewFromInt(1)}
	position := execution.VirtualLot{Instrument: instrument, SignedSteps: 2}
	hub := &gatewayTestHub{snapshot: execution.AccountSnapshot{ActualPositions: []execution.VirtualLot{position}}}
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Client: hub, Account: execution.AccountKey{
		VenueSessionIdentity: "venue", Account: "acc", SettlementDomain: "USDT",
	}}
	app := fiber.New()
	if err := RegisterGatewayReadAPI(app, *deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	for tool, want := range map[string]string{
		"get_exec_status": `"mode":"hub"`, "get_risk_summary": `"gross_exposure":null`,
	} {
		req := gatewayTestRequest(gateway.NodeReadPath, gatewayTestSecret, "gateway-reader", "acc", `{"name":"`+tool+`","arguments":{}}`)
		resp, err := app.Test(req)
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
	deps.Strategies = strat.NewState()
	started, release := make(chan struct{}, 4), make(chan struct{})
	hub := &gatewayTestHub{
		started: started, release: release,
		snapshot: execution.AccountSnapshot{AccountSettledCash: decimal.NewFromInt(21)},
	}
	deps.HubOrderBridge = &biz.HubOrderBridgeConfig{Client: hub, Account: execution.AccountKey{
		VenueSessionIdentity: "venue", Account: "acc", SettlementDomain: "USDT",
	}}
	app := fiber.New()
	if err := RegisterGatewayReadAPI(app, *deps, gatewayTestConfig(t)); err != nil {
		t.Fatal(err)
	}
	read := func(token string) (int, string) {
		req := gatewayTestRequest(gateway.NodeReadPath, token, "gateway-reader", "acc", `{"name":"get_balance","arguments":{}}`)
		resp, err := app.Test(req, 5000)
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
