package mcp

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/mcp"
)

// hand written --read-only whitelist that the Level declarations replaced
var legacyReadOnlyTools = []string{"list_strategies", "get_strategy_source", "get_strategy_params",
	"backtest_preflight", "get_task", "list_tasks", "get_task_center_status", "list_backtests", "get_backtest_summary",
	"get_backtest_orders", "get_backtest_signals", "search_backtest_logs",
	"compare_backtest_results", "compare_backtests", "get_optimize_trials",
	"list_symbols", "get_series_schema", "query_series", "get_data_coverage",
	"get_kb", "get_config_schema", "list_skills", "get_skill", "get_strategy_research_guide",
	"research_status", "research_protocol", "research_check", "research_summary", "research_prune_preview",
	"get_kline", "get_indicator_catalog", "calc_indicator", "get_symbol_info", "get_symbol_gaps",
	"get_backtest_benchmark", "get_opt_trial_detail", "get_task_artifact",
	"get_onboarding_status", "get_setup_config", "get_setup_yaml", "preview_setup_config",
	"factor_validate", "factor_draft", "factor_params_draft", "factor_research_status", "factor_research_artifact",
	"get_deploy_package_status",
	"script_api_ref", "script_validate", "get_script", "list_scripts", "get_script_history", "get_script_runs",
	"list_approval_rules"}

// hand written research-profile list that the Level declarations replaced
var legacyResearchProfileTools = []string{"submit_backtest", "submit_optimize", "submit_data_download", "cancel_task",
	"submit_backtest_batch", "submit_backtest_grid", "rerun_backtest",
	"get_backtest_batch", "get_backtest_config_snapshot", "get_backtest_report_snapshot",
	"get_backtest_order_lifecycle", "get_backtest_factor_timeline", "script_run",
	"test_setup", "factor_research_submit", "research_advance"}

// The read-only set is the Read-level tools of the registry. It must equal the former whitelist except where the
// whitelist was behind the declarations.
func TestReadOnlyToolsFollowDeclaredLevels(t *testing.T) {
	registry := dev.NewEmptyServer().MCPRegistry()
	readOnly := map[string]bool{}
	for _, tool := range registry.ReadOnly().List(mcp.Read) {
		readOnly[tool.Name] = true
	}
	for _, tool := range registry.List(mcp.Edit) {
		if readOnly[tool.Name] != (tool.Level == mcp.Read) {
			t.Errorf("%s (level %v): read-only=%v", tool.Name, tool.Level, readOnly[tool.Name])
		}
		if tool.Level != mcp.Read && slices.Contains(legacyReadOnlyTools, tool.Name) {
			t.Errorf("%s was read-only before but now declares level %v", tool.Name, tool.Level)
		}
	}
	// Intentional differences. Level Read tools the whitelist did not list: the sanitized backtest artifact
	// reads, which belong to the research profile and cannot change state.
	extra := map[string]string{
		"get_backtest_batch":           "lookup of task IDs in a batch",
		"get_backtest_config_snapshot": "sanitized configuration snapshot",
		"get_backtest_factor_timeline": "page of recorded factor decisions",
		"get_backtest_order_lifecycle": "page of recorded order events",
		"get_backtest_report_snapshot": "sanitized report metrics",
		"migrate_strategy_source":      "preview of the automatic API migration of a source file; writes nothing",
	}
	for name := range readOnly {
		if !slices.Contains(legacyReadOnlyTools, name) && extra[name] == "" {
			t.Errorf("%s is read-only now but was not listed and is not a justified difference", name)
		}
	}
	for name := range extra {
		if !readOnly[name] {
			t.Errorf("%s should be read-only: %s", name, extra[name])
		}
	}
	// Whitelisted names the research registry does not declare: live-only tools. They stay readable through
	// the readOnlyHint their own server declares.
	for _, name := range legacyReadOnlyTools {
		if !readOnly[name] && name != "list_approval_rules" {
			t.Errorf("%s was read-only before and is missing from the derived set", name)
		}
	}
	if readOnly["trip_kill_switch"] || readOnly["put_script"] || readOnly["script_run"] {
		t.Error("a write tool is read-only")
	}
}

// The research profile is every research tool below the edit level.
func TestResearchProfileFollowsDeclaredLevels(t *testing.T) {
	registry := dev.NewEmptyServer().MCPRegistry()
	for _, name := range legacyResearchProfileTools {
		if !mcpResearchProfileTool(registry, name) {
			t.Errorf("%s was in the research profile and no longer is", name)
		}
	}
	for _, tool := range registry.List(mcp.Edit) {
		if got := mcpResearchProfileTool(registry, tool.Name); got != (tool.Level <= mcp.Run) {
			t.Errorf("%s (level %v): profile=%v", tool.Name, tool.Level, got)
		}
	}
	if mcpResearchProfileTool(registry, "put_script") || mcpResearchProfileTool(registry, "unknown_tool") {
		t.Error("an edit or unknown tool is in the research profile")
	}
}
