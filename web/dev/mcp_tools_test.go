package dev

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
)

// wireData returns a tool result as a client reads it: its JSON form.
func wireData(t *testing.T, result mcp.Result) map[string]any {
	t.Helper()
	raw, err := json.Marshal(result.Data)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("result is not an object: %s", raw)
	}
	return out
}

func callMCP(t *testing.T, r *mcp.Registry, level mcp.Level, name string, args any) mcp.Result {
	t.Helper()
	raw, err := json.Marshal(args)
	if err != nil {
		t.Fatal(err)
	}
	result := r.Call(t.Context(), level, name, raw)
	// operations answer with serialized JSON; tests inspect it as generic values
	if body, ok := result.Data.(json.RawMessage); ok {
		var value any
		if err := json.Unmarshal(body, &value); err != nil {
			t.Fatal(err)
		}
		result.Data = value
	}
	return result
}

func TestMCPSubmitBacktestIdempotency(t *testing.T) {
	dir := t.TempDir()
	s := newTestDevServerWith(dir, func(d *DevDeps) { d.BacktestPreflight = func(*config.RunSpec) error { return nil } })
	defer s.Stop()
	r := s.MCPRegistry()
	input := map[string]any{
		"idempotency_key": "research-run-1",
		"configs":         map[string]string{"@config.yml": webFactorConfig},
	}
	raw, err := json.Marshal(input)
	if err != nil {
		t.Fatal(err)
	}
	const callers = 6
	var wg sync.WaitGroup
	var results [callers]mcp.Result
	for index := range results {
		wg.Go(func() { results[index] = r.Call(t.Context(), mcp.Run, "submit_backtest", raw) })
	}
	wg.Wait()
	var id int64
	for _, result := range results {
		if result.Error != nil || result.Source.TaskID == nil {
			t.Fatalf("submit: %+v", result)
		}
		if id != 0 && *result.Source.TaskID != id {
			t.Fatalf("same key returned IDs %d and %d", id, *result.Source.TaskID)
		}
		id = *result.Source.TaskID
	}
	if len(s.Notify) != 1 {
		t.Fatalf("expected one queued task, got %d", len(s.Notify))
	}
	task := <-s.Notify
	if task.ID != id {
		t.Fatalf("queue and MCP task IDs differ")
	}
	reopened := newTestDevServer(dir)
	defer reopened.Stop()
	replayed := callMCP(t, reopened.MCPRegistry(), mcp.Run, "submit_backtest", input)
	if replayed.Error != nil || replayed.Source.TaskID == nil || *replayed.Source.TaskID != id || len(reopened.Notify) != 0 {
		t.Fatalf("persisted retry: %+v", replayed)
	}
	found := callMCP(t, reopened.MCPRegistry(), mcp.Read, "get_task", map[string]any{"task_id": id})
	if found.Error != nil || found.Data.(map[string]any)["status"] != float64(ormu.BtStatusInit) {
		t.Fatalf("get task: %+v", found)
	}
	input["separate"] = true
	conflict := callMCP(t, r, mcp.Run, "submit_backtest", input)
	if conflict.Error == nil || conflict.Error.Code != mcp.CodeConflict || conflict.Error.Field != "idempotency_key" {
		t.Fatalf("changed request accepted: %+v", conflict)
	}
}

func TestMCPDevPathsAndEditorWrite(t *testing.T) {
	root, outside := t.TempDir(), t.TempDir()
	server := newTestDevServer(outside)
	defer server.Stop()
	server.Data.Config = config.NewSnapshotWithDirs(nil, outside, root)
	const original = "package sample\n"
	for _, path := range []string{filepath.Join(root, "valid.go"), filepath.Join(outside, "external.go")} {
		if err := os.WriteFile(path, []byte(original), 0600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(filepath.Join(outside, "external.go"), filepath.Join(root, "link.go")); err != nil {
		t.Fatal(err)
	}
	for _, prefix := range []string{"@", "$"} {
		name := prefix + "local.go"
		if err := os.WriteFile(filepath.Join(root, name), []byte(original), 0600); err != nil {
			t.Fatal(err)
		}
		path, err := server.McpProjectPath("."+string(filepath.Separator)+name, true)
		if err != nil {
			t.Fatal(err)
		}
		if resolved, err := server.ProjectPath(path); err != nil || resolved != filepath.Join(root, name) {
			t.Fatalf("resolved project source = %q, %v", resolved, err)
		}
	}
	r := server.MCPRegistry()
	for _, path := range []string{"../external.go", "link.go", "@external.go", filepath.Join(outside, "external.go")} {
		result := callMCP(t, r, mcp.Read, "get_strategy_source", map[string]any{"path": path})
		if result.Error == nil || result.Error.Field != "path" {
			t.Fatalf("accepted %q: %+v", path, result)
		}
	}
	preflight := callMCP(t, r, mcp.Read, "backtest_preflight", map[string]any{
		"configs": map[string]string{"local.yml": webFactorConfig}, "paths": []string{"link.go"},
	})
	if preflight.Error == nil || preflight.Error.Field != "paths" {
		t.Fatalf("preflight accepted a path without inline content: %+v", preflight)
	}
	read := callMCP(t, r, mcp.Read, "get_strategy_source", map[string]any{"path": "valid.go"})
	if read.Error != nil || read.Data.(map[string]any)["data"] != original {
		t.Fatalf("read: %+v", read)
	}
	args := map[string]any{"path": "valid.go", "content": "package changed\n", "digest": read.Data.(map[string]any)["digest"]}
	write := callMCP(t, r, mcp.Read, "save_strategy_source", args)
	if write.Error == nil || write.Error.Stage != "authorization" {
		t.Fatalf("write permitted by default: %+v", write)
	}
	write = callMCP(t, r, mcp.Edit, "save_strategy_source", args)
	if write.Error != nil {
		t.Fatalf("authorized write failed: %+v", write)
	}
	stale := callMCP(t, r, mcp.Edit, "save_strategy_source", args)
	if stale.Error == nil || stale.Error.Field != "digest" {
		t.Fatalf("stale write accepted: %+v", stale)
	}
}

func TestMCPResearchPermissionAndBuildInput(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	r := s.MCPRegistry()
	for _, name := range []string{"submit_backtest", "submit_backtest_batch", "submit_backtest_grid", "rerun_backtest",
		"submit_optimize", "submit_data_download", "cancel_task", "build", "save_strategy_source"} {
		result := r.Call(t.Context(), mcp.Read, name, nil)
		if result.Error == nil || result.Error.Code != mcp.CodeForbidden {
			t.Errorf("%s: read scope returned %+v", name, result)
		}
	}
	for _, args := range []map[string]any{
		{"os": "linux;touch /tmp/payload"}, {"arch": "$(touch /tmp/payload)"}, {"path": "../escape"},
	} {
		result := callMCP(t, r, mcp.Edit, "build", args)
		if result.Error == nil || result.Error.Code != mcp.CodeInvalidArgument {
			t.Errorf("unsafe build input returned %+v", result)
		}
	}
}
