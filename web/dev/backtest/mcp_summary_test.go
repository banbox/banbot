package backtest

import (
	"encoding/json"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/devapi"
)

func summaryJSON(t *testing.T, result mcp.Result) string {
	t.Helper()
	if result.Error != nil {
		t.Fatal(result.Error)
	}
	raw, err := json.Marshal(result.Data)
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

func TestMCPBacktestSummaryIsCompactByDefault(t *testing.T) {
	s, r := artifactTestRegistry(t)
	done := btExtAddTask(t, s, ormu.AddTaskParams{Path: "done", Status: ormu.BtStatusDone, Config: btExtTestConfig})
	dir := filepath.Join(s.BacktestDir(), "done")
	series := strings.Repeat("1234.5,", 20000) + "1"
	artifactTestFile(t, dir, "config.yml", btExtTestConfig)
	artifactTestFile(t, dir, "detail.json", `{"schema_version":1,"orderNum":4,"totProfitPct":2.5,"outDir":"/private/excluded",`+
		`"plots":{"real":[`+series+`]},"pairGrps":[{"title":"BTC/USDT"}],"distortionWarnings":[{"code":"few_trades","severity":"warn","message":"only 4 trades"}]}`)
	artifactTestFile(t, dir, "run_card.json", `{"schema_version":1,"warnings":["few_trades"],"robustness":{"trades":4}}`)
	args := devapi.McpTaskArgs{TaskID: done.ID}
	for _, tool := range []string{"get_backtest_summary", "get_backtest_report_snapshot"} {
		body := summaryJSON(t, callMCP(t, r, mcp.Read, tool, args))
		for _, want := range []string{`"orderNum":4`, "only 4 trades", `"robustness"`} {
			if !strings.Contains(body, want) {
				t.Errorf("%s lacks %s: %s", tool, want, body)
			}
		}
		if len(body) > 8000 || strings.Contains(body, "1234.5,1234.5") || strings.Contains(body, "/private/") {
			t.Errorf("%s is not compact: %d bytes", tool, len(body))
		}
	}
	body := summaryJSON(t, callMCP(t, r, mcp.Read, "get_backtest_summary", map[string]any{"task_id": done.ID, "include": []string{"equity"}}))
	if !strings.Contains(body, "1234.5,1234.5") || strings.Contains(body, "BTC/USDT") {
		t.Errorf("include=equity: %d bytes", len(body))
	}
	body = summaryJSON(t, callMCP(t, r, mcp.Read, "get_backtest_summary", map[string]any{"task_id": done.ID, "include": []string{"all"}}))
	if !strings.Contains(body, "1234.5,1234.5") || !strings.Contains(body, "BTC/USDT") {
		t.Errorf("include=all: %d bytes", len(body))
	}
}

func TestMCPFailedTaskReportsReason(t *testing.T) {
	s, _ := artifactTestRegistry(t)
	r := mcp.NewRegistry("test", "UTC")
	s.RegisterMCPBacktest(r)
	info := "exit status 1: open /Users/someone/bandata/backtest/x/config.yml: no such file, dial postgres://u:hidden-pw@db:5432/x\n  at /srv/code/main.go:12 main.run"
	failed := btExtAddTask(t, s, ormu.AddTaskParams{Path: "failed", Status: ormu.BtStatusFail, Info: info})
	batch := btExtAddTask(t, s, ormu.AddTaskParams{Path: "failed2", Status: ormu.BtStatusFail,
		Info: `{"batchId":"b","info":"run_policy is required"}`})
	body := summaryJSON(t, callMCP(t, r, mcp.Read, "get_task", map[string]any{"task_id": failed.ID}))
	for _, want := range []string{`"failure":"open config.yml: no such file`, "search_backtest_logs"} {
		if !strings.Contains(body, want) {
			t.Errorf("lacks %s: %s", want, body)
		}
	}
	for _, bad := range []string{"/Users/", "hidden-pw", "main.go", "exit status"} {
		if strings.Contains(body, bad) {
			t.Errorf("leaks %s: %s", bad, body)
		}
	}
	body = summaryJSON(t, callMCP(t, r, mcp.Read, "get_task", map[string]any{"task_id": batch.ID}))
	if !strings.Contains(body, `"failure":"run_policy is required"`) {
		t.Errorf("batch failure: %s", body)
	}
}
