package dev

import (
	"encoding/json"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
)

func TestMCPResearchCancellationAndComparison(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(s.Stop)
	r := s.MCPRegistry()
	complete := make([]int64, 0, 2)
	for i, path := range []string{"baseline", "improved"} {
		writeSeparateReport(t, filepath.Join(s.BacktestDir(), path), i*4)
		snapshot := strings.Replace(btExtTestConfig, "lookback: 5", []string{"lookback: 5", "lookback: 10"}[i], 1)
		task := btExtAddTask(t, s, ormu.AddTaskParams{Path: path, Status: ormu.BtStatusDone, Config: snapshot})
		complete = append(complete, task.ID)
	}
	queued := btExtAddTask(t, s, ormu.AddTaskParams{Path: "queued", Status: ormu.BtStatusInit, Config: btExtTestConfig})
	for range 2 {
		result := callMCP(t, r, mcp.Run, "cancel_task", mcpTaskArgs{queued.ID})
		if result.Error != nil || result.Source.TaskID == nil || *result.Source.TaskID != queued.ID ||
			result.Data.(map[string]any)["stage"] != "cancelled" || result.Data.(map[string]any)["terminal"] != true ||
			result.Data.(map[string]any)["updated_at_ms"] == nil {
			t.Fatalf("cancel queued: %+v", result)
		}
	}
	if result := callMCP(t, r, mcp.Run, "cancel_task", mcpTaskArgs{complete[0]}); result.Error == nil || result.Error.Code != mcp.CodeConflict {
		t.Fatalf("cancel completed: %+v", result)
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		t.Fatal(connErr)
	}
	unsupported, err := qu.AddTask(t.Context(), ormu.AddTaskParams{Mode: mcpDownloadMode, Path: "download", Status: ormu.BtStatusInit})
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	if result := callMCP(t, r, mcp.Run, "cancel_task", mcpTaskArgs{unsupported.ID}); result.Error == nil || result.Error.Code != mcp.CodeNotFound {
		t.Fatalf("cancel download: %+v", result)
	}
	args := mcpCompareArgs{TaskIDs: append(complete, queued.ID)}
	result := callMCP(t, r, mcp.Read, "compare_backtests", args)
	if result.Error != nil {
		t.Fatalf("compare: %+v", result)
	}
	var wire struct {
		btComparison
		MetricDeltas []map[string]*float64 `json:"metric_deltas"`
	}
	raw, err := json.Marshal(result.Data)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(wire.Differences, []string{"parameters"}) || len(wire.MetricDeltas) != 3 ||
		wire.Tasks[0].ID != complete[0] || wire.Tasks[1].ID != complete[1] ||
		wire.MetricDeltas[1]["orderNum"] == nil || *wire.MetricDeltas[1]["orderNum"] != 4 ||
		wire.MetricDeltas[1]["sharpe"] != nil || wire.MetricDeltas[2]["orderNum"] != nil {
		t.Fatalf("unexpected comparison: %s", raw)
	}
	if result := callMCP(t, r, mcp.Read, "compare_backtests", mcpCompareArgs{[]int64{queued.ID, queued.ID}}); result.Error == nil || result.Error.Stage != "validation" {
		t.Fatalf("compare duplicate: %+v", result)
	}
}

func TestMCPResearchOptimization(t *testing.T) {
	s, _ := optimizeTestServer(t)
	r := s.MCPRegistry()
	input := OptimizeRequest{IdempotencyKey: "wp9-opt", Sampler: "random", Configs: map[string]string{"@config.yml": optimizeTestConfig}}
	if denied := callMCP(t, r, mcp.Read, "submit_optimize", input); denied.Error == nil || denied.Error.Code != mcp.CodeForbidden {
		t.Fatalf("read-scoped submit: %+v", denied)
	}
	result := callMCP(t, r, mcp.Run, "submit_optimize", input)
	if result.Error != nil || result.Source.TaskID == nil || result.Source.StartMS == nil ||
		result.Data.(map[string]any)["stage"] != "queued" || result.Data.(map[string]any)["updated_at_ms"] == nil {
		t.Fatalf("submit: %+v", result)
	}
	id := *result.Source.TaskID
	if retry := callMCP(t, r, mcp.Run, "submit_optimize", input); retry.Error != nil ||
		retry.Source.TaskID == nil || *retry.Source.TaskID != id {
		t.Fatalf("retry: %+v", retry)
	}
	if result := callMCP(t, r, mcp.Read, "get_task", mcpTaskArgs{id}); result.Error != nil || result.Data.(map[string]any)["mode"] != optimizeMode {
		t.Fatalf("poll optimization task: %+v", result)
	}
	pathArgs := input
	pathArgs.Paths = []string{"other.yml"}
	if result := callMCP(t, r, mcp.Run, "submit_optimize", pathArgs); result.Error == nil || result.Error.Field != "paths" {
		t.Fatalf("submit without inline path contents: %+v", result)
	}
	task, err := s.getOptimizeTask(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := s.optimizeDir(task)
	if err != nil {
		t.Fatal(err)
	}
	name := filepath.Join(dir, optimizeResultsDir, "sample"+opt.TrialFileSuffix)
	if err := os.WriteFile(name, []byte("{\"id\":\"abcdefghijkl\",\"status\":\"ok\"}\n{\"id\":\"mnopqrstuvwx\",\"status\":\"failed\"}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	args := mcpOptimizeTrialsArgs{mcpTaskArgs: mcpTaskArgs{id}, Limit: 1}
	first := callMCP(t, r, mcp.Read, "get_optimize_trials", args)
	if first.Error != nil || first.Source.NextCursor == nil || len(first.Data.(*OptimizeResults).Trials) != 1 {
		t.Fatalf("first page: %+v", first)
	}
	args.mcpOptimizeCursor = first.Source.NextCursor.(mcpOptimizeCursor)
	last := callMCP(t, r, mcp.Read, "get_optimize_trials", args)
	if last.Error != nil || last.Source.NextCursor != nil {
		t.Fatalf("last page: %+v", last)
	}
	if trials := last.Data.(*OptimizeResults).Trials; len(trials) != 1 || trials[0].Status != "failed" {
		t.Fatalf("last page trials: %+v", trials)
	}
	if result := callMCP(t, r, mcp.Run, "cancel_task", mcpTaskArgs{id}); result.Error != nil ||
		result.Data.(map[string]any)["status"] != int64(btStatusCancelled) {
		t.Fatalf("cancel optimization: %+v", result)
	}
}
