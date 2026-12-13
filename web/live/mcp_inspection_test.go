package live

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/web/inspect"
	"github.com/banbox/banbot/web/live/dashboard"
	"github.com/banbox/banbot/web/mcp"
	protocol "github.com/modelcontextprotocol/go-sdk/mcp"
)

func TestLiveMCPInspectorSnapshot(t *testing.T) {
	dir := t.TempDir()
	t.Setenv(dashboard.InspectResultsEnv, dir)
	app, _ := liveMCPTestApp(t, liveApprovalTestConfig())
	session, ctx := liveMCPSession(t, app, "reader", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "get_inspect_result", nil)
	if failed || !strings.Contains(raw, `"available":false`) {
		t.Fatalf("missing snapshot = %s", raw)
	}

	path := filepath.Join(dir, inspect.ResultFilename("acc"))
	report := inspect.Report{
		Account: "acc", Node: "private-node", Summary: "private-summary", SnapshotAt: time.Unix(100, 0).UTC(),
		Findings: []inspect.Finding{
			{Code: "data_gap", Count: 2, Path: "private-path"},
			{Code: "private-code", Count: 9},
		},
		Unavailable: []inspect.Finding{{Code: "disk_low", Count: 1}},
	}
	write := func(report inspect.Report) {
		t.Helper()
		data, err := json.Marshal(report)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(report)
	result, failed, raw := callLiveMCP(t, ctx, session, "get_inspect_result", nil)
	if failed || strings.Contains(raw, "private") || !strings.Contains(raw, `"code":"data_gap","count":2`) ||
		!strings.Contains(raw, `"unavailable":[{"code":"disk_low","count":1}]`) {
		t.Fatalf("inspector tool = %s", raw)
	}
	resource, err := session.ReadResource(ctx, &protocol.ReadResourceParams{URI: dashboard.McpInspectResource})
	var actual any
	if err != nil || len(resource.Contents) != 1 || json.Unmarshal([]byte(resource.Contents[0].Text), &actual) != nil {
		t.Fatalf("inspector resource = %+v, %v", resource, err)
	}
	got, _ := json.Marshal(actual)
	want, _ := json.Marshal(result.Data)
	if string(got) != string(want) {
		t.Fatalf("resource = %s, want %s", got, want)
	}
	report.Account = "blocked"
	write(report)
	result, failed, raw = callLiveMCP(t, ctx, session, "get_inspect_result", nil)
	if !failed || result.Error == nil || result.Error.Code != mcp.CodeUnavailable || strings.Contains(raw, dir) {
		t.Fatalf("account mismatch = %s", raw)
	}
	if _, err := session.ReadResource(ctx, &protocol.ReadResourceParams{URI: dashboard.McpInspectResource}); err == nil {
		t.Fatal("resource accepted a report for another account")
	}
}

func TestLiveMCPDiscoverOwnOperations(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	manager := &liveMCPOrderManager{}
	seedLiveApprovalOrders(h, manager, 1)
	session, ctx := liveMCPSession(t, app, "trader", "acc")
	created, failed, raw := callLiveMCP(t, ctx, session, "close_order", map[string]any{
		"idempotency_key": "private-idempotency-key", "order_id": 1,
	})
	if failed {
		t.Fatalf("request = %s", raw)
	}
	id := created.Data.(map[string]any)["approval_id"]
	listed, failed, raw := callLiveMCP(t, ctx, session, "list_operations", nil)
	page, _ := listed.Data.(map[string]any)
	items, ok := page["items"].([]any)
	if failed || !ok || len(items) != 1 {
		t.Fatalf("own operations = %s", raw)
	}
	item := items[0].(map[string]any)
	if len(item) != 5 || item["id"] != id || item["status"] != "pending" || item["action"] != "close_order" {
		t.Fatalf("operation summary = %s", raw)
	}
	_, failed, raw = callLiveMCP(t, ctx, session, "get_operation", map[string]any{"id": item["id"]})
	if failed || !strings.Contains(raw, `"status":"pending"`) {
		t.Fatalf("operation lookup = %s", raw)
	}
	for _, tc := range []struct{ user, account string }{{"reader", "acc"}, {"approver", "acc"}, {"trader", "blocked"}} {
		other, ctx := liveMCPSession(t, app, tc.user, tc.account)
		_, failed, raw := callLiveMCP(t, ctx, other, "list_operations", nil)
		if failed || !strings.Contains(raw, `"data":{"items":[]}`) {
			t.Errorf("operations for %s/%s = %s", tc.user, tc.account, raw)
		}
	}
	if exits := manager.exitIDs(); len(exits) != 0 {
		t.Fatalf("lookup dispatched exits: %v", exits)
	}
}
