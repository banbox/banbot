package entry

import (
	"testing"

	"github.com/banbox/banbot/web/scriptmcp"
)

func TestReadOnlyMCPWhitelistsOnlyScriptReads(t *testing.T) {
	for _, name := range scriptmcp.ToolNames() {
		if got, want := mcpReadOnlyTool(name), scriptmcp.IsReadTool(name); got != want {
			t.Errorf("%s: read-only whitelist = %v, want %v", name, got, want)
		}
	}
	for _, name := range []string{"script_run", "put_script", "activate_script", "rollback_script", "disable_script"} {
		if mcpReadOnlyTool(name) {
			t.Errorf("%s must not be exposed in read-only mode", name)
		}
	}
	for _, name := range []string{"script_api_ref", "script_validate", "get_script", "list_scripts", "get_script_history", "get_script_runs"} {
		if !mcpReadOnlyTool(name) {
			t.Errorf("%s is missing from the read-only whitelist", name)
		}
	}
}
