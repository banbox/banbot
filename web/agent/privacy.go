package agent

import (
	"encoding/json"
	"slices"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
)

// Only reviewed results are forwarded by default. Logs, arbitrary series,
// reports and raw orders can contain trading data.
func (s *Server) modelToolResult(live bool, tool mcp.Tool, result mcp.Result, full json.RawMessage) string {
	return s.policy().modelToolResult(live, tool, result, full)
}

// sourceTools return strategy source code; their results follow the strategy source switch alone.
var sourceTools = []string{"get_strategy_source", "migrate_strategy_source", "save_strategy_source"}

func (p policy) modelToolResult(live bool, tool mcp.Tool, result mcp.Result, full json.RawMessage) string {
	if slices.Contains(sourceTools, tool.Name) {
		switch {
		case p.source:
			return string(full)
		case result.Error != nil:
			return `{"status":"failed","details":"visible_in_browser_only"}`
		}
		return `{"status":"visible_in_browser_only"}`
	}
	if scriptmcp.IsTool(tool.Name) {
		// Script tools return their own structured failures and approval
		// previews. Contracts, sources and errors are not trading data, but
		// run outputs, logs and effects are withheld unless sharing is on.
		if result.Error != nil || p.trading {
			return string(full)
		}
		return scriptmcp.ModelView(tool.Name, result.Data, full)
	}
	if live && tool.Level > mcp.Read {
		if result.Error != nil {
			return `{"status":"failed","details":"visible_in_browser_only"}`
		}
		// call validates the envelope. Only the public approval reference
		// is needed by the assistant to direct the user to the dashboard.
		data := result.Data.(map[string]any)
		raw, _ := json.Marshal(map[string]any{
			"confirmation_required": true,
			"approval_id":           data["approval_id"],
			"approval_url":          data["approval_url"],
		})
		return string(raw)
	}
	if p.trading {
		return string(full)
	}
	const withheld = `{"status":"visible_in_browser_only"}`
	if result.Error != nil {
		return `{"status":"failed","details":"visible_in_browser_only"}`
	}
	if live {
		// Limits only (no credentials or positions): the assistant restates them to the user.
		if tool.Name == "get_config" || tool.Name == "get_bot_info" || tool.Name == "list_approval_rules" {
			return string(full)
		}
		return withheld
	}
	switch tool.Name {
	case "list_strategies", "get_strategy_params", "get_config_schema", "get_kb", "list_skills", "get_skill",
		"list_symbols", "get_data_coverage",
		// Metadata only: readiness flags, data coverage, indicator names and expression compile reports.
		"get_onboarding_status", "get_symbol_gaps", "get_symbol_info", "get_indicator_catalog", "factor_validate":
		return string(full)
	case "factor_research_submit", "factor_research_status":
		// Only the job handle and state; results stay in the browser.
		if envelope, ok := result.Data.(map[string]any); ok {
			if job, ok := envelope["data"].(map[string]any); ok {
				raw, _ := json.Marshal(map[string]any{"id": job["id"], "status": job["status"]})
				return string(raw)
			}
		}
	case "submit_backtest", "submit_optimize", "submit_data_download", "get_task", "cancel_task":
		if task, ok := result.Data.(map[string]any); ok {
			raw, _ := json.Marshal(map[string]any{
				"task_id": result.Source.TaskID, "mode": task["mode"],
				"status": task["status"], "progress": task["progress"],
			})
			return string(raw)
		}
	}
	return withheld
}
