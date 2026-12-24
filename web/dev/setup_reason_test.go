package dev

import (
	"testing"

	"github.com/banbox/banbot/web/mcp"
)

// A server that fell back to setup-only mode says why to the setup pages and the MCP status tools.
func TestSetupOnlyReason(t *testing.T) {
	const reason = "database ux does not exist: create it with `createdb ux`"
	s := newTestDevServerWith(t.TempDir(), func(d *DevDeps) { d.SetupOnly, d.SetupReason = true, reason })
	defer s.Stop()
	r := s.MCPRegistry()
	for _, tool := range []string{"get_onboarding_status", "get_setup_config"} {
		result := callMCP(t, r, mcp.Read, tool, map[string]any{})
		if result.Error != nil {
			t.Fatalf("%s: %+v", tool, result.Error)
		}
		if got := result.Data.(map[string]any)["setup_reason"]; got != reason {
			t.Errorf("%s: setup_reason = %v in %v", tool, got, result.Data)
		}
	}
}
