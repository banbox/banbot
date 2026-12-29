package live

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
)

func TestMCPAnnotations(t *testing.T) {
	_, h := liveMCPTestApp(t, config.LiveMCPConfig{Enable: true, Level: "trade"})
	r := h.LiveMCPRegistry(nil)
	for _, name := range []string{"get_bot_info", "get_exec_status", "get_risk_summary", "get_kill_switch",
		"get_balance", "list_orders", "list_operations", "get_operation"} {
		if tool, ok := r.Lookup(name); !ok || tool.Level != mcp.Read {
			t.Errorf("instructions name %s, which is not a registered read tool", name)
		}
	}
	for _, tool := range r.List(mcp.Trade) {
		if tool.Level == mcp.Read && tool.Destructive != nil && *tool.Destructive {
			t.Errorf("read tool %s is destructive", tool.Name)
		}
	}
	for _, name := range []string{"close_all_orders", "close_order", "set_job_enabled", "set_trading_switch", "trip_kill_switch"} {
		if tool, ok := r.Lookup(name); !ok || tool.Destructive == nil || !*tool.Destructive {
			t.Errorf("%s is not declared destructive", name)
		}
	}
}
