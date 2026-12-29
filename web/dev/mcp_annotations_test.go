package dev

import (
	"testing"

	"github.com/banbox/banbot/web/mcp"
)

func TestMCPAnnotations(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	r := s.MCPRegistry()
	for _, name := range []string{"get_onboarding_status", "get_strategy_research_guide", "get_kb", "list_strategies",
		"get_data_coverage", "list_tasks", "list_backtests", "get_task"} {
		if tool, ok := r.Lookup(name); !ok || tool.Level != mcp.Read {
			t.Errorf("instructions name %s, which is not a registered read tool", name)
		}
	}
	s.deploy.RegisterMCPDeployments(r)
	for _, tool := range r.List(mcp.Edit) {
		if tool.Level == mcp.Read && tool.Destructive != nil && *tool.Destructive {
			t.Errorf("read tool %s is destructive", tool.Name)
		}
	}
	for _, name := range []string{"cancel_task", "delete_bt_reports", "disable_script", "manage_strategy_file",
		"research_prune", "run_data_maintenance", "start_deploy", "stop_deploy"} {
		if tool, ok := r.Lookup(name); !ok || tool.Destructive == nil || !*tool.Destructive {
			t.Errorf("%s is not declared destructive", name)
		}
	}
}
