package backtest

import (
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/web/workspace/devapi"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/workspace/artifact"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
)

func artifactTestRegistry(t *testing.T) (*Handlers, *mcp.Registry) {
	t.Helper()
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	r := mcp.NewRegistry("test", "UTC")
	s.RegisterArtifactTools(r)
	return s, r
}

func TestMCPArtifactBatchGridAndRerun(t *testing.T) {
	s, r := artifactTestRegistry(t)
	run := artifact.Run{Configs: map[string]string{"@config.yml": btExtTestConfig}}
	grid := artifactGridIn{Run: run, Key: "grid-1", Grid: map[string][]float64{"lookback": {5, 10}}}
	if result := callMCP(t, r, mcp.Read, "submit_backtest_grid", grid); result.Error == nil || result.Error.Code != mcp.CodeForbidden {
		t.Fatalf("read access to queueing: %+v", result)
	}
	first := callMCP(t, r, mcp.Run, "submit_backtest_grid", grid)
	if first.Error != nil {
		t.Fatal(first.Error)
	}
	receipt := mustData[artifact.Receipt](t, first)
	if receipt.BatchID == "" || len(receipt.TaskIDs) != 2 || len(s.Notify) != 2 {
		t.Fatalf("invalid receipt: %+v", receipt)
	}
	for _, tool := range []string{"submit_backtest_grid", "get_backtest_batch"} {
		var args any = grid
		if tool == "get_backtest_batch" {
			args = artifactBatchLookupIn{BatchID: receipt.BatchID}
		}
		replay := callMCP(t, r, mcp.Run, tool, args)
		if replay.Error != nil || !reflect.DeepEqual(mustData[artifact.Receipt](t, replay), receipt) || len(s.Notify) != 2 {
			t.Fatalf("%s: %+v", tool, replay)
		}
	}
	grid.Grid["lookback"] = []float64{15}
	if result := callMCP(t, r, mcp.Run, "submit_backtest_grid", grid); result.Error == nil || result.Error.Code != mcp.CodeConflict {
		t.Fatalf("grid conflict: %+v", result)
	}
	grid.Key = "oversize"
	grid.Grid["lookback"] = make([]float64, report.GridLimit+1)
	if result := callMCP(t, r, mcp.Run, "submit_backtest_grid", grid); result.Error == nil || result.Error.Code != mcp.CodeInvalidArgument {
		t.Fatalf("grid limit: %+v", result)
	}
	batch := artifactBatchIn{Key: "batch-1", Runs: []artifact.Run{run, {Configs: map[string]string{"config.yml": "broken: ["}}}}
	if result := callMCP(t, r, mcp.Run, "submit_backtest_batch", batch); result.Error == nil || result.Error.Code != mcp.CodeInvalidArgument || len(s.Notify) != 2 {
		t.Fatalf("invalid batch: %+v", result)
	}
	batch.Runs[1] = run
	if result := callMCP(t, r, mcp.Run, "submit_backtest_batch", batch); result.Error != nil || len(s.Notify) != 4 {
		t.Fatalf("corrected batch: %+v", result)
	}
	original := btExtAddTask(t, s, ormu.AddTaskParams{Path: "legacy", Config: btExtTestConfig,
		Args: "--datadir /private/unused --separate --config /private/unused --out /private/unused", Status: ormu.BtStatusDone})
	rerun := artifactRerunIn{PersistentTask: report.PersistentTask{TaskID: original.ID}, Key: "rerun-1"}
	first = callMCP(t, r, mcp.Run, "rerun_backtest", rerun)
	replay := callMCP(t, r, mcp.Run, "rerun_backtest", rerun)
	if first.Error != nil || replay.Error != nil || first.Source.TaskID == nil || replay.Source.TaskID == nil ||
		*first.Source.TaskID != *replay.Source.TaskID || len(s.Notify) != 5 {
		t.Fatalf("rerun receipts: %+v, %+v", first, replay)
	}
	for range 4 {
		<-s.Notify
	}
	task := <-s.Notify
	want := "--separate --out $backtest/" + task.Path + " --prg uiPrg --no-default --config $backtest/" + task.Path + "/config.yml"
	if task.Args != want {
		t.Fatalf("unexpected rerun command %q", task.Args)
	}
}

func artifactTestFile(t *testing.T, dir, name, contents string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, name), []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestMCPArtifactSnapshotsSanitizeAndConfine(t *testing.T) {
	s, r := artifactTestRegistry(t)
	done := btExtAddTask(t, s, ormu.AddTaskParams{Path: "done", Status: ormu.BtStatusDone})
	args := devapi.McpTaskArgs{TaskID: done.ID}
	dir := filepath.Join(s.BacktestDir(), "done")
	artifactTestFile(t, dir, "config.yml", strings.Replace(btExtTestConfig, "risk: 0.1", "risk: 0.1, apiToken: hide-token, nested: {1: ignored, password: hide-password}", 1)+
		"accounts: {main: {api_key: hide-account}}\n")
	artifactTestFile(t, dir, "detail.json", `{"orderNum":4,"outDir":"/private/excluded","totFee":1.5,"ulcerIndex":null,"totProfit":{"token":"hide-report"}}`)
	for _, tc := range []struct{ tool, want string }{
		{"get_backtest_config_snapshot", "lookback"},
		{"get_backtest_report_snapshot", `"orderNum":4`},
	} {
		result := callMCP(t, r, mcp.Read, tc.tool, args)
		if result.Error != nil {
			t.Fatal(result.Error)
		}
		raw, err := json.Marshal(result.Data)
		if err != nil || !strings.Contains(string(raw), tc.want) || strings.Contains(string(raw), "hide-") ||
			strings.Contains(string(raw), "postgres://") || strings.Contains(string(raw), "/private/") {
			t.Fatalf("%s: %s, %v", tc.tool, raw, err)
		}
	}
	running := btExtAddTask(t, s, ormu.AddTaskParams{Path: "running", Status: ormu.BtStatusRunning})
	result := callMCP(t, r, mcp.Read, "get_backtest_report_snapshot", devapi.McpTaskArgs{TaskID: running.ID})
	if result.Error == nil || result.Error.Code != mcp.CodeInProgress || !result.Error.Retryable {
		t.Fatalf("running report: %+v", result)
	}
	sibling := btExtAddTask(t, s, ormu.AddTaskParams{Path: "alias", Status: ormu.BtStatusDone})
	if err := os.Symlink(dir, filepath.Join(s.BacktestDir(), "alias")); err != nil {
		t.Fatal(err)
	}
	outside := t.TempDir()
	artifactTestFile(t, outside, "detail.json", `{"orderNum":42}`)
	if err := os.Symlink(filepath.Join(outside, "detail.json"), filepath.Join(dir, "run.json")); err != nil {
		t.Fatal(err)
	}
	traversal := btExtAddTask(t, s, ormu.AddTaskParams{Path: "../done", Status: ormu.BtStatusDone})
	for _, task := range []*ormu.Task{done, sibling, traversal} {
		result := callMCP(t, r, mcp.Read, "get_backtest_report_snapshot", devapi.McpTaskArgs{TaskID: task.ID})
		if result.Error == nil || result.Error.Code != mcp.CodeForbidden {
			t.Fatalf("report path %q: %+v", task.Path, result)
		}
	}
	if result := callMCP(t, r, mcp.Read, "get_backtest_config_snapshot", devapi.McpTaskArgs{TaskID: sibling.ID}); result.Error == nil || result.Error.Code != mcp.CodeForbidden {
		t.Fatalf("config through task symlink: %+v", result)
	}
}

func TestMCPArtifactOrderAndFactorEvidence(t *testing.T) {
	s, r := artifactTestRegistry(t)
	task := btExtAddTask(t, s, ormu.AddTaskParams{Path: "observed", Status: ormu.BtStatusDone})
	dir := filepath.Join(s.BacktestDir(), task.Path)
	artifactTestFile(t, dir, "detail.json", "{}")
	order := map[string]any{"task_id": task.ID, "order_id": 7}
	missing := callMCP(t, r, mcp.Read, "get_backtest_order_lifecycle", order)
	if missing.Error == nil || missing.Error.Code != mcp.CodeNotFound {
		t.Fatalf("missing sidecar: %+v", missing)
	}
	artifactTestFile(t, dir, opt.BacktestLifecycleFile, strings.Repeat(`{"order_id":"7","kind":"entry_created","time_ms":null}`+"\n", 129))
	result := callMCP(t, r, mcp.Read, "get_backtest_order_lifecycle", order)
	page := mustData[op.Page[opt.BacktestLifecycleEvent]](t, result)
	if result.Error != nil || result.Source.NextCursor == nil || page.NextCursor != result.Source.NextCursor || len(page.Items) != 128 {
		t.Fatalf("order page: %+v", result)
	}
	order["cursor"] = result.Source.NextCursor
	result = callMCP(t, r, mcp.Read, "get_backtest_order_lifecycle", order)
	if page = mustData[op.Page[opt.BacktestLifecycleEvent]](t, result); result.Error != nil || result.Source.NextCursor != nil || len(page.Items) != 1 {
		t.Fatalf("final order page: %+v", result)
	}
	order["limit"] = 501
	if result = callMCP(t, r, mcp.Read, "get_backtest_order_lifecycle", order); result.Error == nil || result.Error.Field != "limit" {
		t.Fatalf("order limit: %+v", result)
	}
	run := filepath.Join(dir, "run")
	artifactTestFile(t, run, "run.json", `{"Version":1,"Status":"incomplete","Results":[{"Engine":"factor","StrategyID":"alpha","AccountID":"account"}]}`)
	factor := map[string]any{"task_id": task.ID}
	result = callMCP(t, r, mcp.Read, "get_backtest_factor_timeline", factor)
	if result.Error != nil || !mustData[factorTimelineOut](t, result).Partial {
		t.Fatalf("missing factor events: %+v", result)
	}
	var lines strings.Builder
	for i := 1; i <= report.FactorPageSize+1; i++ {
		fmt.Fprintf(&lines, `{"Kind":"decision","DecisionTime":%d,"PortfolioID":"p%d","Spec":{"StrategyID":"alpha","AccountID":"account","SnapshotID":"s"}}`+"\n", i, i)
	}
	artifactTestFile(t, run, "events.jsonl", lines.String())
	factor["line"] = 1
	result = callMCP(t, r, mcp.Read, "get_backtest_factor_timeline", factor)
	if result.Error != nil || result.Source.NextCursor != op.IntCursor(report.FactorPageSize) || len(mustData[factorTimelineOut](t, result).Decision) == 0 {
		t.Fatalf("factor page: %+v", result)
	}
}
