package research

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	wresearch "github.com/banbox/banbot/web/workspace/research"

	"github.com/banbox/banbot/web/mcp"
)

func TestMCPResearchRejectsUnsupportedRunSchema(t *testing.T) {
	s := newDevServer(testDeps{})
	defer s.Stop()
	root := t.TempDir()
	if err := s.SetResearchRoot(root); err != nil {
		t.Fatal(err)
	}
	run := filepath.Join(root, "run")
	if err := os.Mkdir(run, 0700); err != nil {
		t.Fatal(err)
	}
	manifest, err := json.Marshal(map[string]any{"schema_version": 2, "run_id": "run"})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(run, "run.json"), manifest, 0600); err != nil {
		t.Fatal(err)
	}
	args, err := json.Marshal(wresearch.RunArgs{RunDir: run})
	if err != nil {
		t.Fatal(err)
	}
	registry := mcpRegistry(s)
	for _, name := range []string{"research_check", "research_prune"} {
		result := registry.Call(t.Context(), mcp.Edit, name, args)
		if result.Error == nil || result.Error.Field != "run_dir" ||
			!strings.Contains(result.Error.Reason, "schema 2 research runs are unsupported") ||
			!strings.Contains(result.Error.Reason, "tools installed in this run's workspace") {
			t.Errorf("%s returned %+v", name, result)
		}
	}
	entries, err := os.ReadDir(run)
	if err != nil || len(entries) != 1 || entries[0].Name() != "run.json" {
		t.Fatalf("unexpected run contents after rejection: %v, %v", entries, err)
	}
}

func TestMCPResearchRunDirectoryBoundary(t *testing.T) {
	s := newDevServer(testDeps{})
	defer s.Stop()
	allowed := t.TempDir()
	outside := t.TempDir()
	if err := s.SetResearchRoot(allowed); err != nil {
		t.Fatal(err)
	}
	initArgs := func(dir string) json.RawMessage {
		args, _ := json.Marshal(map[string]any{
			"run_dir": dir, "source_name": "strategy.pine", "source": "strategy source",
			"config": "database: {url: local}\nmarkets: {crypto: {venue: test}}\n", "preset": "light",
			"markets": map[string]any{"markets": map[string]any{"BTC/USDT": map[string]any{}}},
		})
		return args
	}
	r := mcpRegistry(s)
	if found := r.Call(t.Context(), mcp.Edit, "research_init", initArgs(filepath.Join(outside, "run"))); found.Error == nil {
		t.Fatal("MCP initialized an outside run")
	}
	run := filepath.Join(allowed, "run")
	if found := r.Call(t.Context(), mcp.Edit, "research_init", initArgs(run)); found.Error != nil {
		t.Fatalf("MCP could not initialize inside root: %+v", found.Error)
	}
	args, _ := json.Marshal(wresearch.RunArgs{RunDir: run})
	if found := r.Call(t.Context(), mcp.Read, "research_protocol", args); found.Error != nil {
		t.Fatalf("read tool failed: %+v", found.Error)
	}
	if found := r.Call(t.Context(), mcp.Read, "research_prune", args); found.Error == nil {
		t.Fatal("read level exposed cleanup")
	}
	plan := func(raw string) mcp.Result {
		args, err := json.Marshal(struct {
			wresearch.RunArgs
			Plan json.RawMessage `json:"plan"`
		}{wresearch.RunArgs{RunDir: run}, json.RawMessage(raw)})
		if err != nil {
			t.Fatal(err)
		}
		return r.Call(t.Context(), mcp.Edit, "research_plan", args)
	}
	if found := plan(`{"trials":[{"id":"probe","phase":"probe","config":{"time_start":"2024-01-01","time_end":"2024-02-01","pairs":["BTC/USDT"],"run_policy":[{"name":"Example","run_timeframes":["5m"]}]}}]}`); found.Error != nil {
		t.Fatalf("MCP could not plan probe: %+v", found.Error)
	}
	if found := plan(`{"withdraw":{"id":"probe","reason":"skip planned probe"}}`); found.Error != nil {
		t.Fatalf("MCP could not withdraw probe: %+v", found.Error)
	}
	matrix, err := os.ReadFile(filepath.Join(run, "matrix.json"))
	var rows []json.RawMessage
	if err != nil || json.Unmarshal(matrix, &rows) != nil || len(rows) != 0 {
		t.Fatalf("matrix after MCP withdrawal: %s, %v", matrix, err)
	}
	link := filepath.Join(allowed, "escape")
	if err := os.Symlink(outside, link); err == nil {
		if found := r.Call(t.Context(), mcp.Edit, "research_init", initArgs(filepath.Join(link, "run"))); found.Error == nil {
			t.Fatal("MCP followed a symlink outside the root")
		}
	}
}
