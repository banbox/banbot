package live

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
)

func TestLiveCoverageToolsAreLabelled(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	list, err := session.ListTools(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]bool{}
	for _, tool := range list.Tools {
		seen[tool.Name] = true
		if !strings.HasPrefix(tool.Description, "[live] ") {
			t.Fatalf("%s description lacks the [live] marker: %q", tool.Name, tool.Description)
		}
	}
	for _, name := range []string{"get_equity_curve", "get_strategy_equity", "get_today_stats", "get_statistics", "get_group_stats", "get_task_pairs",
		"list_incomes", "get_exchange_positions", "get_close_preview", "refresh_wallet", "start_trade_download",
		"get_trade_download", "get_notification_status", "get_kline"} {
		if !seen[name] {
			t.Fatalf("%s is not registered", name)
		}
	}
	// Trading writes without an approval path must not be reachable.
	for _, name := range []string{"close_exchange_position", "apply_config_edit", "test_notification", "calc_profits"} {
		if seen[name] {
			t.Fatalf("%s must go through approval and is not exposed here", name)
		}
	}
}

func TestLiveCoverageValidation(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	cases := []struct {
		tool  string
		args  map[string]any
		field string
	}{
		{"get_kline", map[string]any{"symbol": "", "timeframe": "1h", "from_ms": 1, "to_ms": 2}, "symbol"},
		{"get_kline", map[string]any{"symbol": "BTC/USDT", "timeframe": "1x", "from_ms": 1, "to_ms": 2}, "timeframe"},
		{"get_kline", map[string]any{"symbol": "BTC/USDT", "timeframe": "1m", "from_ms": 5, "to_ms": 5}, "from_ms"},
		{"get_kline", map[string]any{"symbol": "BTC/USDT", "timeframe": "1m", "from_ms": 1, "to_ms": 1 + 1501*60_000}, "to_ms"},
		{"list_incomes", map[string]any{"type": "realized pnl"}, "type"},
		{"list_incomes", map[string]any{"type": "REALIZED_PNL", "limit": 5000}, "limit"},
		{"get_group_stats", map[string]any{"group_by": "bogus"}, "group_by"},
		{"get_equity_curve", map[string]any{"kind": "wallet"}, "kind"},
		{"get_equity_curve", map[string]any{"max_points": 5000}, "max_points"},
		{"get_equity_curve", map[string]any{"start_ms": 10, "end_ms": 5}, "range"},
		{"get_task_pairs", map[string]any{"start_ms": 10, "end_ms": 5}, "range"},
		{"get_exchange_positions", map[string]any{"symbols": "BTC/USDT,;drop"}, "symbols"},
		{"get_close_preview", map[string]any{"source": "other"}, "source"},
		{"get_close_preview", map[string]any{"source": "bot", "order_id": "-3"}, "order_id"},
		{"get_close_preview", map[string]any{"source": "position", "symbol": "BTC/USDT", "side": "flat", "amount": 1}, "side"},
		{"get_trade_download", map[string]any{"id": "a b", "source": "x"}, "id"},
		{"start_trade_download", map[string]any{"source": "", "start_time": "20240101", "end_time": "20240102", "idempotency_key": "k"}, "source"},
		{"start_trade_download", map[string]any{"source": "trade", "start_time": "20240101", "end_time": "20240102", "idempotency_key": "bad key"}, "idempotency_key"},
	}
	for _, tc := range cases {
		_, failed, raw := callLiveMCP(t, ctx, session, tc.tool, tc.args)
		if !failed || !strings.Contains(raw, `"field":"`+tc.field+`"`) {
			t.Fatalf("%s %v: want field %q, got failed=%v %s", tc.tool, tc.args, tc.field, failed, raw)
		}
	}
}

func TestLiveCoverageWritesNeedOperateLevel(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	session, ctx := liveMCPSession(t, app, "reader", "acc")
	for _, name := range []string{"refresh_wallet", "start_trade_download"} {
		_, failed, _ := callLiveMCP(t, ctx, session, name, map[string]any{"source": "trade", "start_time": "1", "end_time": "2", "idempotency_key": "k"})
		if !failed {
			t.Fatalf("%s ran for a read-only user", name)
		}
	}
}

func TestLiveNotificationStatusHidesCredentials(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	session, ctx := liveMCPSession(t, app, "reader", "acc")
	result, failed, raw := callLiveMCP(t, ctx, session, "get_notification_status", nil)
	if failed || result.Error != nil {
		t.Fatalf("status failed: %s", raw)
	}
	if strings.Contains(raw, "private-webhook") {
		t.Fatalf("credential leaked: %s", raw)
	}
	if !strings.Contains(raw, "test_delivery") {
		t.Fatalf("missing delivery state: %s", raw)
	}
}

func TestLiveWriteJournalReplaysAndConflicts(t *testing.T) {
	_, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	calls := 0
	run := func() (any, error) { calls++; return map[string]any{"id": calls}, nil }
	first, err := h.WriteJournal().Do("tool:acc", "key-1", map[string]any{"a": 1}, run)
	if err != nil {
		t.Fatal(err)
	}
	again, err := h.WriteJournal().Do("tool:acc", "key-1", map[string]any{"a": 1}, run)
	if err != nil || calls != 1 || again.(map[string]any)["id"] != first.(map[string]any)["id"] {
		t.Fatalf("replay ran again: calls=%d err=%v", calls, err)
	}
	_, err = h.WriteJournal().Do("tool:acc", "key-1", map[string]any{"a": 2}, run)
	if failure, ok := err.(*mcp.ToolError); !ok || failure.Code != mcp.CodeConflict {
		t.Fatalf("changed parameters accepted: %v", err)
	}
}

func TestLiveCoverageReusesDashboardHandlers(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	seedLiveApprovalOrders(h, &liveMCPOrderManager{}, 1, 2)
	session, ctx := liveMCPSession(t, app, "reader", "acc")
	result, failed, raw := callLiveMCP(t, ctx, session, "get_today_stats", nil)
	if failed || result.Error != nil || !strings.Contains(raw, "dayOpenNum") {
		t.Fatalf("get_today_stats: %s", raw)
	}
	// Handler failures surface as structured tool errors, not transport errors.
	_, failed, raw = callLiveMCP(t, ctx, session, "get_task_pairs", nil)
	if failed && !strings.Contains(raw, `"code":"unavailable"`) {
		t.Fatalf("unstructured failure: %s", raw)
	}
}
