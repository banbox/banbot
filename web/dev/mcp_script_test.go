package dev

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
)

const devScriptSource = `const meta = {name: 'plain', slot: 'research'};
function run(ctx) { return {columns: ['a'], rows: [[1]]}; }`

func TestMCPScriptToolsByLevel(t *testing.T) {
	dir := t.TempDir()
	s := newTestDevServer(dir)
	defer s.Stop()
	r := s.MCPRegistry()
	has := func(level mcp.Level, name string) bool {
		return slices.ContainsFunc(r.List(level), func(tool mcp.Tool) bool { return tool.Name == name })
	}
	for _, name := range scriptmcp.ToolNames() {
		want := mcp.Read
		switch name {
		case "script_run":
			want = mcp.Run
		case "put_script", "activate_script", "rollback_script", "disable_script":
			want = mcp.Edit
		}
		if !has(want, name) || want > mcp.Read && has(want-1, name) {
			t.Errorf("%s is not registered exactly from level %d", name, want)
		}
	}
	for _, name := range []string{"get_kb"} {
		if !has(mcp.Read, name) {
			t.Errorf("%s missing", name)
		}
	}

	// A fresh data directory gets a file-backed script store.
	saved := callMCP(t, r, mcp.Edit, "put_script", map[string]any{"name": "plain", "source": devScriptSource, "idempotency_key": "k1"})
	if saved.Error != nil {
		t.Fatalf("put_script: %+v", saved.Error)
	}
	if _, err := os.Stat(filepath.Join(dir, "scripts", "plain")); err != nil {
		t.Errorf("script was not persisted under the data directory: %v", err)
	}
	if run := callMCP(t, r, mcp.Run, "script_run", map[string]any{"name": "plain"}); run.Error != nil {
		t.Fatalf("script_run: %+v", run.Error)
	}
	if denied := callMCP(t, r, mcp.Run, "put_script", map[string]any{"name": "x", "source": devScriptSource, "idempotency_key": "k2"}); denied.Error == nil || denied.Error.Code != mcp.CodeForbidden {
		t.Errorf("run level must not write scripts: %+v", denied.Error)
	}
}
