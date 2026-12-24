package live

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/gofiber/fiber/v2"
)

type mcpCallRow struct {
	AtMS       int64  `json:"at_ms"`
	Tool       string `json:"tool"`
	Level      string `json:"level"`
	Class      string `json:"class"`
	KeyID      string `json:"key_id"`
	Client     string `json:"client"`
	Outcome    string `json:"outcome"`
	Error      string `json:"error"`
	DurationMS int64  `json:"duration_ms"`
}

type mcpCallPage struct {
	Enabled       bool         `json:"enabled"`
	RetentionDays int          `json:"retention_days"`
	Calls         []mcpCallRow `json:"calls"`
	NextCursor    string       `json:"next_cursor"`
}

func readMCPCalls(t *testing.T, app *fiber.App, user, account, query string) (mcpCallPage, string) {
	t.Helper()
	code, body := adviceCall(t, app, http.MethodGet, "/api/bot/mcp_calls?"+query, user, account, "")
	var out mcpCallPage
	if code != 200 || json.Unmarshal([]byte(body), &out) != nil {
		t.Fatalf("%s: %d %s", query, code, body)
	}
	return out, body
}

// The administrator of an account can see what AI clients did, including reads and refusals, without
// ever seeing arguments, results or another account.
func TestLiveMCPCallLog(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	mine, ctx := liveMCPSessionWithClient(t, app, "trading-admin", "acc", "bot\u202eclient")
	callLiveMCP(t, ctx, mine, "get_shutdown_progress", nil)
	callLiveMCP(t, ctx, mine, "no_such_tool", map[string]any{"secret": "do-not-store-me"})
	callLiveMCP(t, ctx, mine, "query_audit", map[string]any{"limit": 98765})
	// mcp_calls is HTTP only: a client can neither call it nor learn of it, and asking is logged.
	_, failed, _ := callLiveMCP(t, ctx, mine, "list_mcp_calls", nil)
	if !failed {
		t.Fatal("the call log is reachable as a tool")
	}
	reader, readerCtx := liveMCPSession(t, app, "reader", "acc")
	callLiveMCP(t, readerCtx, reader, "close_order", map[string]any{"order_id": 424242, "idempotency_key": "private-key"})
	other, otherCtx := liveMCPSession(t, app, "trading-admin", "no-manager")
	callLiveMCP(t, otherCtx, other, "get_factor_state", nil)

	page, raw := readMCPCalls(t, app, "trading-admin", "acc", "")
	if !page.Enabled || page.RetentionDays != 30 || len(page.Calls) != 5 {
		t.Fatalf("page: %s", raw)
	}
	byTool := map[string]mcpCallRow{}
	for _, row := range page.Calls {
		byTool[row.Tool] = row
	}
	if row := byTool["get_shutdown_progress"]; row.Outcome != "ok" || row.Class != "read" || row.Level != "read" || row.Client != "botclient" || row.AtMS == 0 || row.Error != "" {
		t.Fatalf("read call: %+v", row)
	}
	if row := byTool["close_order"]; row.Outcome != mcp.CodeForbidden || row.Class != "write" || row.Level != "operate" || row.Error == "" {
		t.Fatalf("refused call: %+v", row)
	}
	if row := byTool["no_such_tool"]; row.Outcome != mcp.CodeNotFound || row.Level != "" {
		t.Fatalf("unknown tool: %+v", row)
	}
	if row := byTool["query_audit"]; row.Outcome != mcp.CodeInvalidArgument {
		t.Fatalf("invalid call: %+v", row)
	}
	for _, leak := range []string{"do-not-store-me", "424242", "private-key", "98765", "get_factor_state", "\u202e"} {
		if strings.Contains(raw, leak) {
			t.Errorf("log exposes %q: %s", leak, raw)
		}
	}

	if got, raw := readMCPCalls(t, app, "trading-admin", "no-manager", ""); len(got.Calls) != 1 || got.Calls[0].Tool != "get_factor_state" {
		t.Fatalf("second account: %s", raw)
	}
	for _, denied := range []struct{ user, account string }{
		{"reader", "acc"}, {"foreign-admin", "acc"}, {"trading-admin", "foreign"},
	} {
		if code, body := adviceCall(t, app, http.MethodGet, "/api/bot/mcp_calls", denied.user, denied.account, ""); code != 403 {
			t.Errorf("%v: %d %s", denied, code, body)
		}
	}

	first, _ := readMCPCalls(t, app, "trading-admin", "acc", "limit=3")
	rest, _ := readMCPCalls(t, app, "trading-admin", "acc", "limit=3&cursor="+first.NextCursor)
	if len(first.Calls) != 3 || first.NextCursor == "" || len(rest.Calls) != 2 || rest.NextCursor != "" {
		t.Fatalf("pages: %+v %+v", first, rest)
	}
	for query, want := range map[string]int{
		"tool=close_order": 1, "outcome=ok": 1, "outcome=forbidden": 1, "outcome=error": 4, "key=nope": 0,
		"to_ms=1": 0, "from_ms=1": 5,
	} {
		if got, raw := readMCPCalls(t, app, "trading-admin", "acc", query); len(got.Calls) != want {
			t.Errorf("%s: %s", query, raw)
		}
	}
}

func TestLiveMCPCallLogDisabled(t *testing.T) {
	app, _ := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, CallLog: config.LiveMCPCallLogConfig{Disable: true}})
	session, ctx := liveMCPSession(t, app, "trading-admin", "acc")
	callLiveMCP(t, ctx, session, "get_shutdown_progress", nil)
	if got, raw := readMCPCalls(t, app, "trading-admin", "acc", ""); got.Enabled || len(got.Calls) != 0 {
		t.Fatalf("disabled log: %s", raw)
	}
}
