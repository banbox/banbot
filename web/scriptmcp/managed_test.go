package scriptmcp

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
)

func TestManagedRobotRefusesScriptWrites(t *testing.T) {
	te := newTestEnv(t, nil)
	t.Setenv(config.ScriptManagedEnv, "true")
	for tool, args := range map[string]any{
		"put_script":      map[string]any{"name": "a", "source": "x", "idempotency_key": "k1"},
		"activate_script": map[string]any{"name": "a", "version": 1, "idempotency_key": "k2"},
		"rollback_script": map[string]any{"name": "a", "to_version": 1, "idempotency_key": "k3"},
	} {
		te.fail(t, mcp.Edit, tool, args, mcp.CodeForbidden)
	}
	te.ok(t, mcp.Edit, "disable_script", map[string]any{"name": "a", "idempotency_key": "k4"})
}
