package live

import (
	"context"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestLiveMCPDiagnostics(t *testing.T) {
	app, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true})
	open, lock := h.OpenOrders("acc")
	lock.Lock()
	open[17] = &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 17, Symbol: "ETH/USDT", Status: ormo.InOutStatusFullEnter, Info: "sensitive-json"},
		Enter:  &ormo.ExOrder{Average: 25, Filled: 4},
		Info:   map[string]any{"raw": "sensitive-order-value"}, OCOGroup: "sensitive-group",
	}
	lock.Unlock()
	journal := lifecycle.Open(filepath.Join(t.TempDir(), "robot.json"))
	if journal == nil {
		t.Fatal("cannot open lifecycle journal")
	}
	t.Cleanup(func() { journal.Finish(nil) })
	journal.BeginStop()
	h.Lifecycle = dashboardLifecycleFixture{journal: journal, readOwner: func(context.Context) *lifecycle.Snapshot {
		return &lifecycle.Snapshot{Current: &lifecycle.Run{StartedMS: 123}}
	}}
	for _, item := range []struct{ account, action string }{
		{"acc", "first-audit"}, {"foreign", "foreign-audit"}, {"acc", "second-audit"},
	} {
		// Unknown actions still audit the attempt, without invoking trading.
		_, err := h.Remote.Run(control.RemoteCommand{Source: control.RemoteSourceWeb, Actor: "sensitive-actor", Account: item.account, Action: item.action})
		if err == nil {
			t.Fatal("unknown audit fixture action succeeded")
		}
	}

	session, ctx := liveMCPSession(t, app, "reader", "acc")
	prompts, err := session.ListPrompts(ctx, nil)
	if err != nil || len(prompts.Prompts) != 1 || prompts.Prompts[0].Name != "readonly_inspection" {
		t.Fatalf("read prompts: %+v, %v", prompts, err)
	}
	prompt, err := session.GetPrompt(ctx, &protocol.GetPromptParams{Name: "readonly_inspection"})
	if err != nil || len(prompt.Messages) != 1 {
		t.Fatalf("read inspection prompt: %+v, %v", prompt, err)
	}
	instruction := prompt.Messages[0].Content.(*protocol.TextContent).Text
	for _, tool := range []string{"get_order_detail", "get_order_lifecycle", "get_shutdown_progress", "get_factor_state", "get_trade_diagnostics", "query_audit"} {
		if !strings.Contains(instruction, tool) {
			t.Errorf("inspection prompt omits %s", tool)
		}
	}
	_, failed, raw := callLiveMCP(t, ctx, session, "get_order_detail", map[string]any{"order_id": 17})
	if failed || !strings.Contains(raw, "ETH/USDT") || strings.Contains(raw, "sensitive-") {
		t.Fatalf("redacted order detail: %s", raw)
	}
	lock.Lock()
	info := open[17].IOrder.Info
	lock.Unlock()
	if info != "sensitive-json" {
		t.Fatal("order detail changed the live order")
	}
	other, otherCtx := liveMCPSession(t, app, "reader", "blocked")
	for _, tc := range []struct {
		tool string
		args map[string]any
		code string
	}{
		{"get_order_detail", map[string]any{"order_id": 17}, mcp.CodeNotFound},
		{"get_factor_state", nil, mcp.CodeForbidden},
		{"get_order_lifecycle", map[string]any{"order_id": 17}, mcp.CodeNotFound},
		{"query_audit", map[string]any{"limit": 201}, mcp.CodeInvalidArgument},
		{"get_order_detail", map[string]any{"order_id": 17, "account": "acc"}, mcp.CodeInvalidArgument},
	} {
		result, failed, raw := callLiveMCP(t, otherCtx, other, tc.tool, tc.args)
		if !failed || result.Error == nil || result.Error.Code != tc.code {
			t.Errorf("%s: %s, expected %s", tc.tool, raw, tc.code)
		}
	}
	_, failed, raw = callLiveMCP(t, ctx, session, "get_shutdown_progress", nil)
	if failed || !strings.Contains(raw, "stop_requested") || !strings.Contains(raw, `"started_ms":123`) {
		t.Fatalf("shutdown progress: %s", raw)
	}
	_, failed, raw = callLiveMCP(t, otherCtx, other, "get_shutdown_progress", nil)
	if failed || strings.Contains(raw, "stop_requested") || !strings.Contains(raw, `"current":null`) {
		t.Fatalf("unbound shutdown progress: %s", raw)
	}
	_, failed, raw = callLiveMCP(t, otherCtx, other, "get_trade_diagnostics", nil)
	if failed || !strings.Contains(raw, `"drawdowns":[]`) || !strings.Contains(raw, `"holding_duration"`) {
		t.Fatalf("missing history diagnostics: %s", raw)
	}
	first, failed, raw := callLiveMCP(t, ctx, session, "query_audit", map[string]any{"limit": 1})
	if failed || first.Source.NextCursor != "MQ" || !strings.Contains(raw, "second-audit") ||
		strings.Contains(raw, "first-audit") || strings.Contains(raw, `"actor"`) || strings.Contains(raw, "sensitive-actor") {
		t.Fatalf("audit first page: %s", raw)
	}
	second, failed, raw := callLiveMCP(t, ctx, session, "query_audit", map[string]any{"limit": 1, "cursor": first.Source.NextCursor})
	if failed || second.Source.NextCursor != nil || !strings.Contains(raw, "first-audit") || strings.Contains(raw, "foreign-audit") {
		t.Fatalf("audit last page: %s", raw)
	}
	_, failed, raw = callLiveMCP(t, otherCtx, other, "query_audit", nil)
	if failed || !strings.Contains(raw, `"records":[]`) {
		t.Fatalf("audit for another account: %s", raw)
	}
}

func TestLiveMCPFactorPairPages(t *testing.T) {
	app, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true})
	h.Deps.DefaultAccount = "acc"
	h.Deps.Config = config.NewSpecWithDirs(&config.Config{
		Accounts:  h.Deps.AccountConfigs(),
		APIServer: h.ConfigView().APIServer,
		Policies:  []*config.RunPolicyConfig{{More: map[string]any{"engine": config.EngineFactor}}},
	}, t.TempDir(), "")
	h.Deps.Callbacks = &dashboardPairSource{}
	session, ctx := liveMCPSession(t, app, "reader", "acc")
	for offset, expected := range []string{`"symbols":["A","B"]`, `"strategy":"busy"`} {
		result, failed, raw := callLiveMCP(t, ctx, session, "get_factor_state", map[string]any{"limit": 1, "cursor": op.IntCursor(int64(offset))})
		var next any
		if offset == 0 {
			next = op.IntCursor(int64(offset + 1))
		}
		if failed || !strings.Contains(raw, expected) || result.Source.NextCursor != next {
			t.Fatalf("factor page %d: %s", offset, raw)
		}
	}
}
