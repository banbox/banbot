package agent

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/llm"
	"github.com/banbox/banbot/web/mcp"
	"github.com/cloudwego/eino/schema"
	"github.com/gofiber/fiber/v2"
)

func TestAgentTradingDataSharing(t *testing.T) {
	for _, share := range []bool{false, true} {
		name := "default"
		if share {
			name = "opt-in"
		}
		t.Run(name, func(t *testing.T) {
			reg := mcp.NewRegistry("test", "UTC")
			for _, tool := range []string{"get_balance", "list_orders", "get_exec_status", "get_risk_summary", "tail_log", "query_series"} {
				mcp.Register(reg, tool, tool, mcp.Read, func(context.Context, struct{}, *mcp.Source) (any, error) {
					return map[string]string{"private": "trading-data-sentinel"}, nil
				})
			}
			cfg := &config.Config{LLMModels: map[string]*llm.LLMModelConfig{"model": {AgentShareTradingData: share}}}
			s := NewServer(t.Context(), cfg)
			s.withModel(scriptedModel{next: func(_ context.Context, history []*schema.Message) (*schema.StreamReader[*schema.Message], error) {
				initial := history[0].Content
				if strings.Contains(initial, "private-account") != share || strings.Contains(initial, "private-symbol") != share {
					t.Errorf("unexpected model context: %s", initial)
				}
				if history[len(history)-1].Role == schema.Tool {
					for _, msg := range history[3:] {
						if strings.Contains(msg.Content, "trading-data-sentinel") != share {
							t.Errorf("unexpected tool message: %s", msg.Content)
						}
					}
					return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, Content: "complete"}}), nil
				}
				var calls []schema.ToolCall
				for _, tool := range reg.List(mcp.Read) {
					calls = append(calls, schema.ToolCall{ID: tool.Name, Type: "function",
						Function: schema.FunctionCall{Name: tool.Name, Arguments: "{}"}})
				}
				return schema.StreamReaderFromArray([]*schema.Message{{Role: schema.Assistant, ToolCalls: calls}}), nil
			}})
			app := fiber.New()
			access := Access{Registry: reg, Live: true, Account: "private-account"}
			app.Post("/", func(c *fiber.Ctx) error { return s.Chat(c, access) })
			status, body := post(t, app, "/", `{"messages":[{"role":"user","content":"inspect"}],"context":{"symbol":"private-symbol"}}`, "")
			if status != 200 || strings.Count(body, "trading-data-sentinel") != 6 || !strings.Contains(body, "event: done") {
				t.Fatalf("browser tool data missing: status %d, body %s", status, body)
			}
			if !share {
				status, _ = post(t, app, "/", `{"messages":[{"role":"user","content":"inspect"}],"share_trading_data":true}`, "")
				if status != 409 {
					t.Fatalf("stale sharing preference should be rejected, got %d", status)
				}
			}
		})
	}
}

func TestAgentPrivateResearchTaskResult(t *testing.T) {
	id := int64(23)
	s := &Server{}
	result := mcp.Result{Source: mcp.Source{TaskID: &id}, Data: map[string]any{
		"mode": "backtest", "status": 2, "progress": 0.25, "profitRate": 21,
	}}
	body := s.modelToolResult(false, mcp.Tool{Name: "get_task"}, result, encodeResult(result))
	if !strings.Contains(body, `"task_id":23`) || !strings.Contains(body, `"progress":0.25`) || strings.Contains(body, "profitRate") {
		t.Fatalf("unexpected task metadata: %s", body)
	}
	if body := s.modelToolResult(false, mcp.Tool{Name: "get_backtest_orders"}, result, encodeResult(result)); !strings.Contains(body, "visible_in_browser_only") {
		t.Fatalf("backtest orders sent to model: %s", body)
	}
}

func TestAgentSharingRequiresExplicitModelConfig(t *testing.T) {
	models := map[string]*llm.LLMModelConfig{"parent": {AgentShareTradingData: true}, "child": {Extend: "parent"}}
	if err := llm.ResolveModels(models); err != nil {
		t.Fatal(err)
	}
	if models["child"].AgentShareTradingData || !models["parent"].AgentShareTradingData {
		t.Fatalf("unexpected parent/child sharing settings")
	}
}
