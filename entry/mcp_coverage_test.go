package entry

import (
	"testing"

	"github.com/banbox/banbot/web/dev"
	"github.com/banbox/banbot/web/mcp"
)

// A write tool must never reach --read-only, and every Read-level research
// tool must be known to the read-only or research-profile lists.
func TestReadOnlyWhitelistMatchesResearchTools(t *testing.T) {
	for _, tool := range (&dev.DevServer{}).MCPRegistry().List(mcp.Edit) {
		listed := mcpReadOnlyTool(tool.Name)
		if tool.Level != mcp.Read && listed {
			t.Errorf("%s (level %v) is exposed in read-only mode", tool.Name, tool.Level)
		}
		if tool.Level == mcp.Read && !listed && !mcpResearchProfileTool(tool.Name) {
			t.Errorf("%s is a read tool missing from the read-only whitelist", tool.Name)
		}
		if tool.Level == mcp.Run && !mcpResearchProfileTool(tool.Name) {
			t.Errorf("%s is a run-level tool missing from the research profile", tool.Name)
		}
	}
}

func TestReadOnlyWhitelistIncludesApprovalRules(t *testing.T) {
	if !mcpReadOnlyTool("list_approval_rules") || mcpReadOnlyTool("trip_kill_switch") {
		t.Fatal("list_approval_rules must be read-only listed and write tools must not")
	}
}
