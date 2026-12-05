package agent

import (
	"encoding/json"

	"github.com/banbox/banbot/web/mcp"
)

// Only reviewed results are forwarded by default. Logs, arbitrary series,
// reports and write previews can contain trading data as well as raw orders.
func (s *Server) modelToolResult(live bool, name string, result mcp.Result, full json.RawMessage) string {
	if s.shareTradingData {
		return string(full)
	}
	const withheld = `{"status":"visible_in_browser_only"}`
	if result.Error != nil {
		return `{"status":"failed","details":"visible_in_browser_only"}`
	}
	if live {
		if name == "get_config" || name == "get_bot_info" {
			return string(full)
		}
		return withheld
	}
	switch name {
	case "list_strategies", "get_strategy_params", "get_config_schema", "get_kb", "list_skills", "get_skill",
		"list_symbols", "get_data_coverage":
		return string(full)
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
