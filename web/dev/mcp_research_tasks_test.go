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
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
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
		got, _ := resultData[map[string]any](t, result)
		if result.Error != nil || result.Source.TaskID == nil || *result.Source.TaskID != queued.ID ||
			got["stage"] != "cancelled" || got["terminal"] != true {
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
	if result := callMCP(t, r, mcp.Run, "cancel_task", mcpTaskArgs{unsupported.ID}); result.Error == nil {
		t.Fatalf("cancel download: %+v", result)
	}
	args := mcpCompareIn{TaskIDs: append(complete, queued.ID)}
	result := callMCP(t, r, mcp.Read, "compare_backtests", args)
	if result.Error != nil {
		t.Fatalf("compare: %+v", result)
	}
	var wire struct {
		report.Comparison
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
	if result := callMCP(t, r, mcp.Read, "compare_backtests", mcpCompareIn{[]int64{queued.ID, queued.ID}}); result.Error == nil || result.Error.Stage != "validation" {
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
	args := map[string]any{"task_id": id, "limit": 1}
	first := callMCP(t, r, mcp.Read, "get_optimize_trials", args)
	firstPage, _ := resultData[optimizeTrialsOut](t, first)
	if first.Error != nil || first.Source.NextCursor == nil || firstPage.NextCursor != first.Source.NextCursor || len(firstPage.Trials) != 1 {
		t.Fatalf("first page: %+v", first)
	}
	args["cursor"] = first.Source.NextCursor
	last := callMCP(t, r, mcp.Read, "get_optimize_trials", args)
	lastPage, _ := resultData[optimizeTrialsOut](t, last)
	if last.Error != nil || last.Source.NextCursor != nil || len(lastPage.Trials) != 1 || lastPage.Trials[0].Status != "failed" {
		t.Fatalf("last page: %+v", last)
	}
	args["cursor"] = "not-a-cursor"
	if bad := callMCP(t, r, mcp.Read, "get_optimize_trials", args); bad.Error == nil || bad.Error.Field != "cursor" {
		t.Fatalf("bad cursor: %+v", bad)
	}
	args["limit"] = 501
	if over := callMCP(t, r, mcp.Read, "get_optimize_trials", args); over.Error == nil || over.Error.Field != "limit" {
		t.Fatalf("oversize limit: %+v", over)
	}
	detail := callMCP(t, r, mcp.Read, "get_opt_trial_detail", map[string]any{"task_id": id, "trial": "short"})
	if detail.Error == nil || detail.Error.Field != "trial" {
		t.Fatalf("trial id: %+v", detail)
	}
	if result := callMCP(t, r, mcp.Run, "cancel_task", mcpTaskArgs{id}); result.Error != nil ||
		func() int64 { out, _ := resultData[cancelOut](t, result); return out.Status }() != btStatusCancelled {
		t.Fatalf("cancel optimization: %+v", result)
	}
}

func TestOptimizeTrialCursorRoundTrip(t *testing.T) {
	got, err := parseTrialCursor(trialCursor{Trials: 3, Windows: 7}.String())
	if err != nil || got != (trialCursor{Trials: 3, Windows: 7}) {
		t.Fatalf("cursor=%+v err=%v", got, err)
	}
	if zero, err := parseTrialCursor(""); err != nil || zero != (trialCursor{}) {
		t.Fatalf("first page: %+v %v", zero, err)
	}
	for _, bad := range []string{"%%%", trialCursor{Trials: -1}.String()} {
		if _, err := parseTrialCursor(bad); err == nil {
			t.Errorf("cursor %q accepted", bad)
		}
	}
}

func TestPageFactorTimelineCutsToLimit(t *testing.T) {
	tl := report.FactorTimeline{Decisions: make([]report.FactorDecision, 5), More: true}
	out := pageFactorTimeline(tl, 10, 2)
	if len(out.Decisions) != 2 || !out.More || out.NextCursor != op.IntCursor(12) {
		t.Fatalf("cut page: %+v", out)
	}
	last := pageFactorTimeline(report.FactorTimeline{Decisions: make([]report.FactorDecision, 2)}, 10, 50)
	if last.More || last.NextCursor != "" {
		t.Fatalf("last page: %+v", last)
	}
}
