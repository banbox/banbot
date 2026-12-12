package dev

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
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
	s := newTestDevServer(dir)
	defer s.Stop()
	s.backtestPreflight = func(*config.RunSpec) error { return nil }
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
	if len(s.notify) != 1 {
		t.Fatalf("expected one queued task, got %d", len(s.notify))
	}
	task := <-s.notify
	if task.ID != id {
		t.Fatalf("queue and MCP task IDs differ")
	}
	reopened := newTestDevServer(dir)
	defer reopened.Stop()
	replayed := callMCP(t, reopened.MCPRegistry(), mcp.Run, "submit_backtest", input)
	if replayed.Error != nil || replayed.Source.TaskID == nil || *replayed.Source.TaskID != id || len(reopened.notify) != 0 {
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
		path, err := server.mcpProjectPath("."+string(filepath.Separator)+name, true)
		if err != nil {
			t.Fatal(err)
		}
		if resolved, err := server.parsePath(path); err != nil || resolved != filepath.Join(root, name) {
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

func TestMCPQuerySeriesPreservesCustomValuesAndNull(t *testing.T) {
	r := mcp.NewRegistry("test", "UTC")
	mcp.Register(r, "query_series", "Series test", mcp.Read,
		func(_ context.Context, _ struct{}, source *mcp.Source) (any, error) {
			result := &base.SeriesResult{Data: []*orm.DataSeries{
				{TimeMS: 1, Values: map[string]any{"excluded": true}},
				{TimeMS: 2, Values: map[string]any{"large": int64(9007199254740993), "flag": true, "label": "funding", "nullable": nil}},
				{TimeMS: 3, Values: map[string]any{"next": true}},
			}}
			paginateMCPSeries(result, source, 1, 1)
			return result, nil
		})
	result := callMCP(t, r, mcp.Read, "query_series", struct{}{})
	raw, err := json.Marshal(result)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{`"next_cursor":2`, `"large":9007199254740993`, `"flag":true`, `"label":"funding"`, `"nullable":null`} {
		if !strings.Contains(string(raw), want) {
			t.Fatalf("serialized response missing %s: %s", want, raw)
		}
	}
	if strings.Contains(string(raw), "excluded") || strings.Contains(string(raw), `"next":`) {
		t.Fatalf("wrong page: %s", raw)
	}
}

func TestMCPDownloadUsesSharedWorkerAndTaskID(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer func() { s.Stop(); s.Join() }()
	bindTestMarkets(s, fakeVenue("fixture", banexg.MarketSpot))
	var calls int
	s.maintenance = func(_ context.Context, deps *data.RuntimeDeps, args *DataToolsArgs, _ *utils.StagedPrg) *errs.Error {
		calls++
		if exg.VenueID(deps.Exchange) != "fixture" || deps.Symbols != s.Data.Symbols || args.Market != "fixture_spot" || args.Action != "download" || args.Pairs[0] != "BTC/USDT" || args.Periods[0] != "1m" {
			return errs.NewMsg(errs.CodeParamInvalid, "incorrect maintenance arguments")
		}
		return nil
	}
	args := map[string]any{"idempotency_key": "download-1", "market": "fixture_spot",
		"pairs": []string{"BTC/USDT"}, "periods": []string{"1m"}, "start_ms": 60000, "end_ms": 180000}
	registry := s.MCPRegistry()
	submitted := callMCP(t, registry, mcp.Run, "submit_data_download", args)
	if submitted.Error != nil || submitted.Source.TaskID == nil {
		t.Fatalf("submit download: %+v", submitted)
	}
	retried := callMCP(t, registry, mcp.Run, "submit_data_download", args)
	if retried.Error != nil || retried.Source.TaskID == nil || *submitted.Source.TaskID != *retried.Source.TaskID {
		t.Fatalf("retry download: %+v", retried)
	}
	s.Join()
	found := callMCP(t, registry, mcp.Read, "get_task", map[string]any{"task_id": *submitted.Source.TaskID})
	if found.Error != nil || found.Data.(map[string]any)["status"] != float64(ormu.BtStatusDone) || calls != 1 {
		t.Fatalf("download result: %+v (worker calls: %d)", found, calls)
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
