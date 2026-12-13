package research

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/web/dev/backtest"

	"github.com/banbox/banbot/opt/repro"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
)

func TestBacktestDeterminismHTTPAndMCP(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	writeTask := func(relative, equity string) int64 {
		dir := filepath.Join(s.BacktestDir(), relative)
		if err := os.MkdirAll(dir, 0700); err != nil {
			t.Fatal(err)
		}
		for name, text := range map[string]string{
			"detail.json": `{"orderNum":0,"plots":{"labels":["t"],"real":[` + equity + `]}}`,
			"orders.csv":  "symbol,entAt,exitAt,strategy,profit\n",
		} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
		}
		return btExtAddTask(t, s, ormu.AddTaskParams{Path: relative, Status: ormu.BtStatusDone}).ID
	}
	left, right := writeTask("left", "1"), writeTask("right", "2")
	path := func(a, b int64) string {
		return fmt.Sprintf("compare_backtest_results?left_task_id=%d&right_task_id=%d", a, b)
	}
	var result repro.Comparison
	btExtRequest(t, s, http.MethodGet, path(left, right), nil, http.StatusOK, &result)
	const first = "/reports/main/detail/plots/real/0"
	if result.Equal || result.Difference == nil || result.Difference.Path != first {
		t.Fatalf("HTTP result = %+v", result)
	}
	registry := mcpRegistry(s)
	args := backtest.BtDeterminismArgs{LeftTaskID: left, RightTaskID: right}
	response := callMCP(t, registry, mcp.Read, "compare_backtest_results", args)
	comparison, ok := resultData[repro.Comparison](t, response)
	if response.Error != nil || !ok || comparison.Equal || comparison.Difference == nil || comparison.Difference.Path != first {
		t.Fatalf("MCP result = %+v", response)
	}
	btExtRequest(t, s, http.MethodGet, path(left, left), nil, http.StatusBadRequest, nil)
	waiting := btExtAddTask(t, s, ormu.AddTaskParams{Path: "queued", Status: ormu.BtStatusInit}).ID
	btExtRequest(t, s, http.MethodGet, path(left, waiting), nil, http.StatusConflict, nil)
	linkPath := filepath.Join(s.BacktestDir(), "escape")
	if err := os.Symlink(t.TempDir(), linkPath); err != nil {
		t.Fatal(err)
	}
	escape := btExtAddTask(t, s, ormu.AddTaskParams{Path: "escape", Status: ormu.BtStatusDone}).ID
	btExtRequest(t, s, http.MethodGet, path(left, escape), nil, http.StatusUnprocessableEntity, nil)
}
