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

func TestAgentCoverageToolsWithheldUnlessMetadata(t *testing.T) {
	s := &Server{}
	result := mcp.Result{Data: map[string]any{"secret": "market-sentinel"}}
	full := encodeResult(result)
	for _, name := range []string{"get_onboarding_status", "get_symbol_gaps", "get_symbol_info", "get_indicator_catalog", "factor_validate"} {
		if body := s.modelToolResult(false, mcp.Tool{Name: name}, result, full); !strings.Contains(body, "market-sentinel") {
			t.Errorf("%s metadata should reach the model: %s", name, body)
		}
	}
	// Configuration, K-lines, results, notes and deployment output stay in the browser.
	for _, name := range []string{"get_setup_config", "get_setup_yaml", "preview_setup_config", "get_kline", "calc_indicator",
		"get_backtest_benchmark", "get_opt_trial_detail", "get_task_artifact", "update_bt_note", "delete_bt_reports",
		"preview_deploy", "start_deploy", "factor_research_artifact", "factor_draft", "factor_params_draft", "run_data_maintenance"} {
		if body := s.modelToolResult(false, mcp.Tool{Name: name}, result, full); strings.Contains(body, "market-sentinel") {
			t.Errorf("%s output reached the model: %s", name, body)
		}
	}
	for _, name := range []string{"get_equity_curve", "get_incomes", "get_exchange_positions", "get_close_preview", "get_statistics",
		"get_group_stats", "get_today_stats", "get_task_pairs", "get_notification_status", "get_trade_download", "get_kline"} {
		if body := s.modelToolResult(true, mcp.Tool{Name: name}, result, full); strings.Contains(body, "market-sentinel") {
			t.Errorf("live %s output reached the model: %s", name, body)
		}
	}
	job := mcp.Result{Data: map[string]any{"data": map[string]any{"id": "job1", "status": "running", "error": "cfg-path-sentinel"}}}
	body := s.modelToolResult(false, mcp.Tool{Name: "factor_research_status"}, job, encodeResult(job))
	if !strings.Contains(body, `"id":"job1"`) || strings.Contains(body, "sentinel") {
		t.Errorf("job handle = %s", body)
	}
	shared := &Server{shareTradingData: true}
	if body := shared.modelToolResult(false, mcp.Tool{Name: "get_kline"}, result, full); !strings.Contains(body, "market-sentinel") {
		t.Errorf("opt-in sharing should forward: %s", body)
	}
}

func TestLiveApprovalRulesForwardedToModel(t *testing.T) {
	s := NewServer(t.Context(), &config.Config{})
	tool := mcp.Tool{Name: "list_approval_rules", Level: mcp.Read}
	full := `{"data":{"rules":[]}}`
	if got := s.modelToolResult(true, tool, mcp.Result{Data: map[string]any{}}, []byte(full)); got != full {
		t.Fatalf("limits withheld from the model: %s", got)
	}
	if got := s.modelToolResult(true, mcp.Tool{Name: "get_balance", Level: mcp.Read}, mcp.Result{Data: map[string]any{}}, []byte(full)); got == full {
		t.Fatal("other live reads must stay withheld")
	}
}
