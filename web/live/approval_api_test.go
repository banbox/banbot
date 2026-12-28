package live

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/web/approval"
	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

const (
	liveApprovalPassword = "human-approval-password"
)

var liveApprovalIDPattern = regexp.MustCompile(`^[0-9a-f]{32}$`)

func liveApprovalTestConfig() config.LiveMCPConfig {
	return config.LiveMCPConfig{
		Enable: true, Level: "trade",
		Approvals: config.LiveMCPApprovalConfig{
			Enable: true, Node: "test-node",
			Rules: []config.LiveMCPApprovalRule{{
				Principal: "trader", Account: "acc",
				Actions: []string{"close_order", "close_all_orders", "force_enter", "set_job_params",
					"enable_job", "disable_job", "pause_entries", "resume_entries"},
				Pairs: []string{"ETH/USDT"}, Strategies: []string{"test-strategy"},
				MaxOrder:      map[string]float64{"USDT": 1000, "legal": 1000},
				MaxCumulative: map[string]float64{"USDT": 5000, "legal": 5000},
				MaxCalls:      20, MaxInFlight: 8,
			}},
		},
	}
}

func seedLiveApprovalOrders(h *apiHandlers, manager *liveMCPOrderManager, ids ...int64) {
	h.Deps.Trading.SetOrderManager("acc", manager)
	if h.Deps.Symbols == nil {
		h.Deps.Symbols = catalog.NewCatalogForVenue("approval-test")
	}
	eth := &orm.Instrument{ID: 7, Scope: h.Deps.Symbols.Venue(), Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	h.Deps.Symbols.Cache(eth)
	h.Deps.Market.Prices.SetPriceAt(h.NowMS(), eth, 25, 25)
	orders, lock := h.OpenOrders("acc")
	lock.Lock()
	defer lock.Unlock()
	for _, id := range ids {
		orders[id] = &ormo.InOutOrder{
			IOrder: &ormo.IOrder{ID: id, Sid: 7, Symbol: "ETH/USDT", Strategy: "test-strategy", Status: ormo.InOutStatusFullEnter},
			Enter:  &ormo.ExOrder{Average: 25, Filled: 4},
		}
	}
}

// liveApprovalRequest calls the approval routes with the old resource-style suffixes: "" lists, "/<id>" reads one
// and "/<id>/<verb>" decides it.
func liveApprovalRequest(t *testing.T, app *fiber.App, method, suffix, user, account, password string) (int, []byte) {
	t.Helper()
	path, payload := "/api/bot/approvals", map[string]string{"password": password}
	if parts := strings.Split(strings.TrimPrefix(suffix, "/"), "/"); suffix != "" {
		payload["id"] = parts[0]
		if len(parts) == 2 {
			path = "/api/bot/approval/" + parts[1]
		} else {
			path = "/api/bot/approval?id=" + url.QueryEscape(parts[0])
		}
	}
	var body io.Reader
	if method == http.MethodPost {
		raw, err := json.Marshal(payload)
		if err != nil {
			t.Fatal(err)
		}
		body = strings.NewReader(string(raw))
	}
	req := httptest.NewRequest(method, path, body)
	if user != "" {
		req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, user))
	}
	req.Header.Set("X-Account", account)
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, raw
}

func liveApprovalJSON(t *testing.T, raw []byte) map[string]any {
	t.Helper()
	var payload map[string]any
	if err := json.Unmarshal(raw, &payload); err != nil || payload == nil {
		t.Fatalf("expected a JSON object, got %s (%v)", raw, err)
	}
	return payload
}

func liveApprovalCreation(t *testing.T, raw string) (string, map[string]any) {
	t.Helper()
	result := liveApprovalJSON(t, []byte(raw))
	data, ok := result["data"].(map[string]any)
	if !ok {
		t.Fatalf("missing approval data: %s", raw)
	}
	id, _ := data["approval_id"].(string)
	preview, ok := data["preview"].(map[string]any)
	if !liveApprovalIDPattern.MatchString(id) || !strings.HasSuffix(fmt.Sprint(data["approval_url"]), "/dash/approvals?id="+id) ||
		data["confirmation_required"] != true || data["account"] != "acc" || !ok {
		t.Fatalf("invalid approval receipt: %s", raw)
	}
	for _, key := range []string{"token", "approval_token", "confirmation_token", "confirm_token", "confirmed", "submitted"} {
		if strings.Contains(raw, `"`+key+`":`) {
			t.Fatalf("approval receipt exposes %q: %s", key, raw)
		}
	}
	return id, preview
}

func getLiveApproval(t *testing.T, app *fiber.App, id string) map[string]any {
	t.Helper()
	status, raw := liveApprovalRequest(t, app, http.MethodGet, "/"+id, "approver", "acc", "")
	if status != http.StatusOK {
		t.Fatalf("GET approval %s returned %d: %s", id, status, raw)
	}
	return liveApprovalJSON(t, raw)
}

func waitLiveApproval(t *testing.T, app *fiber.App, id string) map[string]any {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		record := getLiveApproval(t, app, id)
		switch record["status"] {
		case "pending", "approved", "dispatching":
			if time.Now().Before(deadline) {
				time.Sleep(10 * time.Millisecond)
				continue
			}
			t.Fatalf("approval %s did not finish: %+v", id, record)
		default:
			return record
		}
	}
}

func TestLiveApprovalRequesterCannotUseLegacyWrite(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	req := httptest.NewRequest(http.MethodPost, "/api/bot/exit_order", strings.NewReader(`{"order_id":"1"}`))
	req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, "trader"))
	req.Header.Set("X-Account", "acc")
	req.Header.Set("Content-Type", "application/json")
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden || len(manager.exitIDs()) != 0 {
		t.Fatalf("requester legacy close returned %d, dispatched %v", resp.StatusCode, manager.exitIDs())
	}
}

func TestLiveApprovalDispatchFailsClosed(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
	}{
		{"emergency block", http.StatusForbidden},
		{"write failure", http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, h := liveMCPTestApp(t, liveApprovalTestConfig())
			manager := &liveMCPOrderManager{}
			seedLiveApprovalOrders(h, manager, 1)
			session, ctx := liveMCPSession(t, app, "trader", "acc")
			_, failed, raw := callLiveMCP(t, ctx, session, "close_order", map[string]any{"order_id": 1, "idempotency_key": "fail-closed"})
			if failed {
				t.Fatal(raw)
			}
			id, _ := liveApprovalCreation(t, raw)
			if tc.status == http.StatusForbidden {
				if err := os.WriteFile(h.Approvals.BlockFile(), nil, 0600); err != nil {
					t.Fatal(err)
				}
			} else {
				if _, err := h.Approvals.Store.DB().Exec(`CREATE TRIGGER refuse_approval BEFORE UPDATE ON approvals
					WHEN NEW.status='dispatching' BEGIN SELECT RAISE(ABORT, 'test write failure'); END`); err != nil {
					t.Fatal(err)
				}
			}
			status, body := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
			if status != tc.status || len(manager.exitIDs()) != 0 || getLiveApproval(t, app, id)["status"] != "pending" {
				t.Fatalf("failed approval returned %d %s, dispatched %v", status, body, manager.exitIDs())
			}
		})
	}
}

func TestLiveApprovalCloseLifecycle(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1, 2, 3)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	args := map[string]any{"idempotency_key": "close"}
	_, failed, raw := callLiveMCP(t, ctx, session, "close_all_orders", args)
	if failed {
		t.Fatal(raw)
	}
	id, preview := liveApprovalCreation(t, raw)
	notional, _ := preview["notional"].(map[string]any)
	targets, _ := preview["targets"].([]any)
	if len(targets) != 3 || notional["USDT"] != float64(300) {
		t.Fatalf("unexpected close preview: %+v", preview)
	}
	second, secondCtx := liveMCPSessionWithClient(t, app, "trader", "acc", "replacement-client")
	_, failed, raw = callLiveMCP(t, secondCtx, second, "close_all_orders", args)
	if failed {
		t.Fatal(raw)
	}
	if replayID, _ := liveApprovalCreation(t, raw); replayID != id {
		t.Fatalf("same principal replay returned %s, want %s", replayID, id)
	}
	status, body := liveApprovalRequest(t, app, http.MethodGet, "", "approver", "acc", "")
	if status != http.StatusOK {
		t.Fatalf("list returned %d: %s", status, body)
	}
	list := liveApprovalJSON(t, body)
	items, _ := list["items"].([]any)
	if list["enabled"] != true || list["can_approve"] != true || list["pending_count"] != float64(1) || len(items) != 1 {
		t.Fatalf("unexpected approval list: %s", body)
	}
	listed, _ := items[0].(map[string]any)
	if listed["id"] != id {
		t.Fatalf("listed approval = %+v, want %s", listed, id)
	}
	record := getLiveApproval(t, app, id)
	if record["status"] != "pending" || record["applicant"] != "trader" ||
		record["action"] != "close_all_orders" || record["node"] != "test-node" || record["account"] != "acc" {
		t.Fatalf("unexpected pending record: %+v", record)
	}
	operationArgs := map[string]any{"id": id}
	_, failed, raw = callLiveMCP(t, ctx, session, "get_operation", operationArgs)
	if failed || !strings.Contains(raw, `"status":"pending"`) {
		t.Fatalf("requester's MCP operation lookup: %s", raw)
	}
	reader, readerCtx := liveMCPSession(t, app, "reader", "acc")
	_, failed, raw = callLiveMCP(t, readerCtx, reader, "get_operation", operationArgs)
	if !failed || strings.Contains(raw, `"preview":`) {
		t.Fatalf("operation was visible to a different principal: %s", raw)
	}
	if exits := manager.exitIDs(); len(exits) != 0 {
		t.Fatalf("preview dispatched exits: %v", exits)
	}
	status, body = liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
	if status != http.StatusOK && status != http.StatusAccepted {
		t.Fatalf("approve returned %d: %s", status, body)
	}
	record = waitLiveApproval(t, app, id)
	result, _ := record["result"].(map[string]any)
	if record["status"] != "succeeded" || record["approver"] != "approver" || result["close_count"] != float64(3) {
		t.Fatalf("unexpected completed record: %+v", record)
	}
	status, body = liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
	if status != http.StatusConflict {
		t.Fatalf("replayed approve returned %d: %s", status, body)
	}
	if again := waitLiveApproval(t, app, id); again["status"] != "succeeded" {
		t.Fatalf("replay changed terminal state: %+v", again)
	}
	if exits := slices.Sorted(slices.Values(manager.exitIDs())); !slices.Equal(exits, []int64{1, 2, 3}) {
		t.Fatalf("dispatched exits = %v, want [1 2 3]", exits)
	}
	rows, err := h.Remote.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Source: control.RemoteSourceMCP, Limit: 10})
	if err != nil || len(rows) != 1 || rows[0].Actor != "trader/test-client" || rows[0].Status != "ok" {
		t.Fatalf("expected one successful dispatch in the MCP audit: %+v (%v)", rows, err)
	}
}

func TestLiveApprovalRejectsLegacyConfirm(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	for _, tc := range []struct {
		tool string
		args map[string]any
	}{
		{"close_order", map[string]any{"order_id": 1}},
		{"close_all_orders", map[string]any{}},
		{"force_enter", map[string]any{"pair": "ETH/USDT", "strategy": "test-strategy", "tf": "1m", "side": "long", "cost": 10}},
		{"set_job_params", map[string]any{"pair": "ETH/USDT", "strategy": "test-strategy", "tf": "1m", "params": map[string]float64{"size": 1}}},
		{"set_job_enabled", map[string]any{"pair": "ETH/USDT", "strategy": "test-strategy", "tf": "1m", "enabled": true}},
		{"set_trading_switch", map[string]any{"enabled": false, "disable_hours": 1}},
	} {
		t.Run(tc.tool, func(t *testing.T) {
			tc.args["idempotency_key"] = tc.tool
			tc.args["confirm"] = true
			result, failed, raw := callLiveMCP(t, ctx, session, tc.tool, tc.args)
			if !failed || result.Error == nil || result.Error.Code != mcp.CodeForbidden || strings.Contains(raw, `"approval_id":`) {
				t.Fatalf("legacy confirm was accepted: %s", raw)
			}
		})
	}
	status, raw := liveApprovalRequest(t, app, http.MethodGet, "", "approver", "acc", "")
	if status != http.StatusOK || liveApprovalJSON(t, raw)["pending_count"] != float64(0) {
		t.Fatalf("legacy confirmation left requests behind: %d %s", status, raw)
	}
	if len(manager.exitIDs()) != 0 || h.Remote.EntryPauseUntil("acc") != 0 {
		t.Fatal("legacy confirmation changed trading state")
	}
}

func TestLiveApprovalIdempotencyConflict(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1, 2)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	args := map[string]any{"idempotency_key": "close-one", "order_id": 1}
	_, failed, raw := callLiveMCP(t, ctx, session, "close_order", args)
	if failed {
		t.Fatal(raw)
	}
	id, _ := liveApprovalCreation(t, raw)
	args["order_id"] = 2
	_, failed, raw = callLiveMCP(t, ctx, session, "close_order", args)
	if !failed || strings.Contains(raw, `"approval_id":`) {
		t.Fatalf("changed request reused an idempotency key: %s", raw)
	}
	args["idempotency_key"] = "close-two"
	_, failed, raw = callLiveMCP(t, ctx, session, "close_order", args)
	if failed {
		t.Fatal(raw)
	}
	newID, _ := liveApprovalCreation(t, raw)
	if newID == id {
		t.Fatalf("distinct requests share ID %s", id)
	}
	if record := getLiveApproval(t, app, id); record["status"] != "pending" || len(manager.exitIDs()) != 0 {
		t.Fatalf("conflicting request changed original approval or trading state: %+v", record)
	}
}

func TestLiveApprovalTradingSwitch(t *testing.T) {
	for _, tc := range []struct {
		action  string
		enabled bool
		hours   int
	}{
		{"pause_entries", false, 2},
		{"resume_entries", true, 0},
	} {
		t.Run(tc.action, func(t *testing.T) {
			app, h := liveMCPTestApp(t, liveApprovalTestConfig())
			seedLiveApprovalOrders(h, &liveMCPOrderManager{})
			if tc.enabled {
				_, err := h.Remote.Run(control.RemoteCommand{
					Source: control.RemoteSourceWeb, Account: "acc", Action: control.RemoteActionSetEntryPause, DisableHours: 2,
				})
				if err != nil {
					t.Fatal(err)
				}
			}
			session, ctx := liveMCPSession(t, app, "trader", "acc")
			before := h.Remote.EntryPauseUntil("acc")
			_, failed, raw := callLiveMCP(t, ctx, session, "set_trading_switch", map[string]any{
				"idempotency_key": tc.action, "enabled": tc.enabled, "disable_hours": tc.hours,
			})
			if failed {
				t.Fatal(raw)
			}
			id, _ := liveApprovalCreation(t, raw)
			if record := getLiveApproval(t, app, id); record["action"] != tc.action || record["status"] != "pending" {
				t.Fatalf("unexpected pending switch approval: %+v", record)
			}
			if after := h.Remote.EntryPauseUntil("acc"); after != before {
				t.Fatalf("preview changed entry pause from %d to %d", before, after)
			}
			status, body := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
			if status != http.StatusOK && status != http.StatusAccepted {
				t.Fatalf("approve returned %d: %s", status, body)
			}
			record := waitLiveApproval(t, app, id)
			if record["status"] != "succeeded" {
				t.Fatalf("unexpected completed switch approval: %+v", record)
			}
			until := h.Remote.EntryPauseUntil("acc")
			if tc.enabled && until != 0 || !tc.enabled && until <= h.NowMS() {
				t.Fatalf("enabled=%t produced entry pause %d", tc.enabled, until)
			}
			result, _ := record["result"].(map[string]any)
			if got, ok := result["entry_until_ms"].(float64); !ok || got != float64(until) {
				t.Fatalf("entry_until_ms = %v, want %d", result["entry_until_ms"], until)
			}
		})
	}
}

func TestLiveApprovalCloseOverLimit(t *testing.T) {
	cfg := liveApprovalTestConfig()
	cfg.Approvals.Rules[0].MaxOrder["USDT"] = 99
	app, h := liveMCPTestApp(t, cfg)
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "close_order", map[string]any{"order_id": 1, "idempotency_key": "over-limit"})
	if !failed || strings.Contains(raw, `"approval_id":`) {
		t.Fatalf("close above the USDT limit was accepted: %s", raw)
	}
	status, body := liveApprovalRequest(t, app, http.MethodGet, "", "approver", "acc", "")
	if status != http.StatusOK || liveApprovalJSON(t, body)["pending_count"] != float64(0) || len(manager.exitIDs()) != 0 {
		t.Fatalf("close above the USDT limit left an approval or dispatched: %d %s", status, body)
	}
}

func TestLiveApprovalDecisionAuthorization(t *testing.T) {
	dir := t.TempDir()
	cfg := liveApprovalTestConfig()
	app, h := liveMCPTestAppInDir(t, cfg, dir)
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "close_order", map[string]any{"order_id": 1, "idempotency_key": "authorization"})
	if failed {
		t.Fatal(raw)
	}
	id, _ := liveApprovalCreation(t, raw)
	cfg.Approvals.Node = "other-node"
	otherNode, _ := liveMCPTestAppInDir(t, cfg, dir)
	for _, tc := range []struct {
		name, user, account, password string
		app                           *fiber.App
		want                          int
	}{
		{"unauthenticated", "", "acc", liveApprovalPassword, app, http.StatusUnauthorized},
		{"wrong password", "approver", "acc", "wrong-password", app, http.StatusUnauthorized},
		{"non-admin", "reader", "acc", "private-password", app, http.StatusForbidden},
		{"self approval", "trader", "acc", "requester-password", app, http.StatusForbidden},
		{"foreign admin", "foreign-admin", "acc", liveApprovalPassword, app, http.StatusForbidden},
		{"foreign account", "foreign-admin", "foreign", liveApprovalPassword, app, http.StatusNotFound},
		{"other node", "approver", "acc", liveApprovalPassword, otherNode, http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, body := liveApprovalRequest(t, tc.app, http.MethodPost, "/"+id+"/approve", tc.user, tc.account, tc.password)
			if status != tc.want {
				t.Fatalf("approve returned %d, want %d: %s", status, tc.want, body)
			}
		})
	}
	for _, invalidID := range []string{
		"A" + id[1:], id + "0", url.PathEscape("../" + id), url.PathEscape(id + "' OR '1'='1"),
	} {
		t.Run(invalidID, func(t *testing.T) {
			status, body := liveApprovalRequest(t, app, http.MethodGet, "/"+invalidID, "approver", "acc", "")
			if status != http.StatusBadRequest && status != http.StatusNotFound {
				t.Fatalf("invalid ID detail returned %d: %s", status, body)
			}
			status, body = liveApprovalRequest(t, app, http.MethodPost, "/"+invalidID+"/approve", "approver", "acc", liveApprovalPassword)
			if status != http.StatusBadRequest && status != http.StatusNotFound {
				t.Fatalf("invalid ID decision returned %d: %s", status, body)
			}
		})
	}
	if record := getLiveApproval(t, app, id); record["status"] != "pending" || len(manager.exitIDs()) != 0 {
		t.Fatalf("unauthorized request changed state: %+v", record)
	}
	status, body := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/reject", "approver", "acc", liveApprovalPassword)
	if status != http.StatusOK {
		t.Fatalf("reject returned %d: %s", status, body)
	}
	status, body = liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
	if status != http.StatusConflict {
		t.Fatalf("approve after rejection returned %d: %s", status, body)
	}
	if record := waitLiveApproval(t, app, id); record["status"] != "rejected" || len(manager.exitIDs()) != 0 {
		t.Fatalf("rejected approval changed state or dispatched: %+v", record)
	}
}

func TestLiveApprovalStaleClose(t *testing.T) {
	for _, tc := range []struct {
		name   string
		tool   string
		change func(*apiHandlers, *liveMCPOrderManager)
	}{
		{"missing order", "close_order", func(h *apiHandlers, _ *liveMCPOrderManager) {
			orders, lock := h.OpenOrders("acc")
			lock.Lock()
			defer lock.Unlock()
			delete(orders, 1)
		}},
		{"changed fill", "close_order", func(h *apiHandlers, _ *liveMCPOrderManager) {
			orders, lock := h.OpenOrders("acc")
			lock.Lock()
			defer lock.Unlock()
			orders[1].Enter.Filled++
		}},
		{"new order", "close_all_orders", func(h *apiHandlers, manager *liveMCPOrderManager) {
			seedLiveApprovalOrders(h, manager, 2)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			app, h := liveMCPTestApp(t, liveApprovalTestConfig())
			manager := &liveMCPOrderManager{}
			seedLiveApprovalOrders(h, manager, 1)
			session, ctx := liveMCPSession(t, app, "trader", "acc")
			args := map[string]any{"idempotency_key": "stale"}
			if tc.tool == "close_order" {
				args["order_id"] = 1
			}
			_, failed, raw := callLiveMCP(t, ctx, session, tc.tool, args)
			if failed {
				t.Fatal(raw)
			}
			id, _ := liveApprovalCreation(t, raw)
			tc.change(h, manager)
			status, body := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
			if status != http.StatusConflict {
				t.Fatalf("approve for a stale preview returned %d: %s", status, body)
			}
			if record := waitLiveApproval(t, app, id); record["status"] != "stale" || len(manager.exitIDs()) != 0 {
				t.Fatalf("stale approval dispatched or had wrong status: %+v", record)
			}
		})
	}
}

func TestLiveApprovalFailedDispatchCannotReplay(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	manager := &liveMCPOrderManager{fail: true}
	seedLiveApprovalOrders(h, manager, 1)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "close_order", map[string]any{"order_id": 1, "idempotency_key": "failed"})
	if failed {
		t.Fatal(raw)
	}
	id, _ := liveApprovalCreation(t, raw)
	status, body := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
	if status != http.StatusOK && status != http.StatusAccepted {
		t.Fatalf("approve returned %d: %s", status, body)
	}
	record := waitLiveApproval(t, app, id)
	if record["status"] != "failed" && record["status"] != "unknown" {
		t.Fatalf("unexpected failed dispatch record: %+v", record)
	}
	status, body = liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
	if status != http.StatusConflict {
		t.Fatalf("replayed failed approval returned %d: %s", status, body)
	}
	if replay := waitLiveApproval(t, app, id); replay["status"] != record["status"] {
		t.Fatalf("replay changed dispatch result: %+v", replay)
	}
	if exits := manager.exitIDs(); !slices.Equal(exits, []int64{1}) {
		t.Fatalf("failed dispatch attempts = %v, want [1]", exits)
	}
}

func TestLiveApprovalPartialCloseReceipt(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	manager := &liveMCPOrderManager{failID: 2}
	seedLiveApprovalOrders(h, manager, 1, 2)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "close_all_orders", map[string]any{"idempotency_key": "partial"})
	if failed {
		t.Fatal(raw)
	}
	id, _ := liveApprovalCreation(t, raw)
	status, body := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
	if status != http.StatusOK {
		t.Fatalf("approve returned %d: %s", status, body)
	}
	if record := waitLiveApproval(t, app, id); record["status"] != "partial" {
		t.Fatalf("expected partial dispatch: %+v", record)
	}
	_, failed, raw = callLiveMCP(t, ctx, session, "get_operation", map[string]any{"id": id})
	var receipt struct {
		Data struct {
			Result approval.Result `json:"result"`
		} `json:"data"`
	}
	want := []control.RemoteCloseOutcome{
		{OrderID: 1, Pair: "ETH/USDT", Strategy: "test-strategy", Status: "submitted"},
		{OrderID: 2, Pair: "ETH/USDT", Strategy: "test-strategy", Status: "unknown"},
	}
	if failed || json.Unmarshal([]byte(raw), &receipt) != nil || receipt.Data.Result.CloseCount != 1 ||
		receipt.Data.Result.FailedCount != 1 || !slices.Equal(receipt.Data.Result.Targets, want) {
		t.Fatalf("unexpected partial receipt by ID: %s", raw)
	}
}

func TestLiveApprovalRechecksEachCloseSubmission(t *testing.T) {
	for _, change := range []string{"block", "quantity", "state"} {
		t.Run(change, func(t *testing.T) {
			app, h := liveMCPTestApp(t, liveApprovalTestConfig())
			var callbackErr error
			var firstReq strat.ExitReq
			manager := &liveMCPOrderManager{onExit: func(order *ormo.InOutOrder, req *strat.ExitReq) {
				if order.ID != 1 {
					return
				}
				firstReq = *req
				if change == "block" {
					callbackErr = os.WriteFile(h.Approvals.BlockFile(), nil, 0600)
					return
				}
				orders, lock := h.OpenOrders("acc")
				lock.Lock()
				if change == "quantity" {
					orders[2].Enter.Filled++
				} else {
					orders[2].Short = !orders[2].Short
				}
				lock.Unlock()
			}}
			seedLiveApprovalOrders(h, manager, 1, 2)
			session, ctx := liveMCPSession(t, app, "trader", "acc")
			_, failed, raw := callLiveMCP(t, ctx, session, "close_all_orders", map[string]any{"idempotency_key": change})
			if failed {
				t.Fatal(raw)
			}
			id, _ := liveApprovalCreation(t, raw)
			status, body := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", liveApprovalPassword)
			if status != http.StatusOK {
				t.Fatalf("approve returned %d: %s", status, body)
			}
			record := waitLiveApproval(t, app, id)
			wantReason := "preview_changed"
			if change == "block" {
				wantReason = "authorization_changed"
			}
			if exits := manager.exitIDs(); callbackErr != nil || !slices.Equal(exits, []int64{1}) ||
				record["status"] != "partial" || record["reason"] != wantReason ||
				firstReq.Amount != 4 || !firstReq.FilledOnly || firstReq.UnFillOnly {
				t.Fatalf("receipt=%+v exits=%v request=%+v callback error=%v", record, exits, firstReq, callbackErr)
			}
		})
	}
}

// The approvals list is paged by cursor: a short limit answers a page with next_cursor, following the cursor
// reaches every record once, and the last page has no cursor.
func TestLiveApprovalListPagesByCursor(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	seedLiveApprovalOrders(h, &liveMCPOrderManager{}, 1, 2, 3)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	want := map[string]bool{}
	for i, key := range []string{"a", "b", "c"} {
		_, failed, raw := callLiveMCP(t, ctx, session, "close_order", map[string]any{"idempotency_key": key, "order_id": i + 1})
		if failed {
			t.Fatal(raw)
		}
		id, _ := liveApprovalCreation(t, raw)
		want[id] = true
	}
	got := map[string]bool{}
	cursor, pages := "", 0
	for {
		query := "?limit=2"
		if cursor != "" {
			query += "&cursor=" + url.QueryEscape(cursor)
		}
		status, body := listApprovalPage(t, app, query)
		if status != http.StatusOK {
			t.Fatalf("page %d returned %d: %s", pages, status, body)
		}
		list := liveApprovalJSON(t, body)
		items, _ := list["items"].([]any)
		if len(items) > 2 || list["pending_count"] != float64(3) {
			t.Fatalf("page %d: %d items, pending %v", pages, len(items), list["pending_count"])
		}
		for _, item := range items {
			id, _ := item.(map[string]any)["id"].(string)
			if got[id] {
				t.Fatalf("approval %s listed twice", id)
			}
			got[id] = true
		}
		pages++
		cursor, _ = list["next_cursor"].(string)
		if cursor == "" {
			break
		}
		if pages > 3 {
			t.Fatal("the cursor never ends")
		}
	}
	if pages != 2 || len(got) != 3 {
		t.Fatalf("pages=%d got=%v want=%v", pages, got, want)
	}
	for id := range want {
		if !got[id] {
			t.Errorf("approval %s missing from the pages", id)
		}
	}
	if status, _ := listApprovalPage(t, app, "?limit=51"); status != http.StatusBadRequest {
		t.Fatalf("limit above the bound returned %d", status)
	}
}

func listApprovalPage(t *testing.T, app *fiber.App, query string) (int, []byte) {
	t.Helper()
	req := httptest.NewRequest(http.MethodGet, "/api/bot/approvals"+query, nil)
	req.Header.Set("X-Authorization", "Bearer "+liveMCPToken(t, "approver"))
	req.Header.Set("X-Account", "acc")
	resp, err := app.Test(req, 120000)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, raw
}

func TestLiveApprovalPasswordRecheckIsRateLimited(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "close_order", map[string]any{"order_id": 1, "idempotency_key": "brute-force"})
	if failed {
		t.Fatal(raw)
	}
	id, _ := liveApprovalCreation(t, raw)
	approve := func(password string) int {
		status, _ := liveApprovalRequest(t, app, http.MethodPost, "/"+id+"/approve", "approver", "acc", password)
		return status
	}
	for i := range 5 {
		if status := approve("wrong-password"); status != http.StatusUnauthorized {
			t.Fatalf("wrong password %d returned %d", i, status)
		}
	}
	if status := approve(liveApprovalPassword); status != http.StatusTooManyRequests {
		t.Fatalf("locked user was not refused: %d", status)
	}
	if record := getLiveApproval(t, app, id); record["status"] != "pending" || len(manager.exitIDs()) != 0 {
		t.Fatalf("locked request changed state: %+v", record)
	}
}
