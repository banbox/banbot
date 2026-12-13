package agent

import (
	"strings"
	"testing"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
)

func TestAgentScriptToolPrivacy(t *testing.T) {
	run := mcp.Result{Data: map[string]any{
		"ok": true, "hash": "h", "summary": "ok in 1ms", "output_shape": "array[2]", "slot": "research",
		"output": []any{"SECRET-ROW"}, "logs": []any{map[string]any{"text": "SECRET-LOG"}},
		"notices": []any{map[string]any{"message": "SECRET-NOTICE"}}, "intents": []any{map[string]any{"symbol": "SECRET"}},
	}}
	failed := mcp.Result{Data: map[string]any{"ok": false, "stage": "run", "suggestion": "fix line 3", "error": map[string]any{"kind": "runtime", "hint": "use ctx.data"}}}
	for _, live := range []bool{false, true} {
		for _, tool := range scriptmcp.ToolNames() {
			level := mcp.Read
			if !scriptmcp.IsReadTool(tool) {
				level = mcp.Trade
			}
			if tool == "script_run" {
				level = mcp.Operate
			}
			s := &Server{}
			body := s.modelToolResult(live, mcp.Tool{Name: tool, Level: level}, run, encodeResult(run))
			switch tool {
			case "script_run":
				if strings.Contains(body, "SECRET") || !strings.Contains(body, "output_shape") || !strings.Contains(body, "summary") {
					t.Errorf("live=%v script_run leaked or lost fields: %s", live, body)
				}
				fb := s.modelToolResult(live, mcp.Tool{Name: tool, Level: level}, failed, encodeResult(failed))
				if !strings.Contains(fb, "fix line 3") || !strings.Contains(fb, "use ctx.data") {
					t.Errorf("live=%v failure hints must reach the model: %s", live, fb)
				}
			case "get_script_runs":
				recs := mcp.Result{Data: []map[string]any{{"id": 1, "ok": true, "output": "SECRET", "logs": []string{"SECRET"}, "name": "a"}}}
				body = s.modelToolResult(live, mcp.Tool{Name: tool, Level: level}, recs, encodeResult(recs))
				if strings.Contains(body, "SECRET") || !strings.Contains(body, `"name":"a"`) {
					t.Errorf("live=%v get_script_runs: %s", live, body)
				}
			default:
				if body == `{"status":"visible_in_browser_only"}` || strings.Contains(body, "approval_id") && tool != "activate_script" {
					t.Errorf("live=%v %s must be visible to the model: %s", live, tool, body)
				}
			}
		}
	}
	// Sharing on forwards everything, including outputs.
	shared := &Server{shareTradingData: true}
	if body := shared.modelToolResult(false, mcp.Tool{Name: "script_run", Level: mcp.Operate}, run, encodeResult(run)); !strings.Contains(body, "SECRET-ROW") {
		t.Errorf("shared output missing: %s", body)
	}
}
