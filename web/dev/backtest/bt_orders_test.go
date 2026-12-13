package backtest

import (
	"fmt"
	"github.com/banbox/banbot/web/workspace/report"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

func TestBacktestOrdersPageWithCursor(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	task := btExtAddTask(t, s, ormu.AddTaskParams{Path: "orders", Status: ormu.BtStatusDone})
	dir := filepath.Join(s.BacktestDir(), "orders")
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	var orders []*ormo.InOutOrder
	for i := int64(1); i <= 5; i++ {
		orders = append(orders, &ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: "BTC", EnterAt: i, ExitAt: i + 1, Profit: float64(i)}})
	}
	if err := ormo.DumpOrdersGobItems(filepath.Join(dir, "orders.gob"), orders); err != nil {
		t.Fatal(err)
	}
	var first, second, last btOrdersOut
	path := fmt.Sprintf("bt_orders?task_id=%d&sort_field=profit&sort_order=desc&include_result_index=true&limit=2", task.ID)
	btExtRequest(t, s, http.MethodGet, path, nil, http.StatusOK, &first)
	if first.Total != 5 || len(first.Items) != 2 || first.NextCursor == "" || first.Items[0].Profit != 5 || len(first.ResultIndices) != 2 {
		t.Fatalf("first page = %+v", first)
	}
	btExtRequest(t, s, http.MethodGet, path+"&cursor="+first.NextCursor, nil, http.StatusOK, &second)
	if len(second.Items) != 2 || second.Items[0].Profit != 3 || second.NextCursor == "" {
		t.Fatalf("second page = %+v", second)
	}
	btExtRequest(t, s, http.MethodGet, path+"&cursor="+second.NextCursor, nil, http.StatusOK, &last)
	if len(last.Items) != 1 || last.NextCursor != "" || last.Items[0].Profit != 1 {
		t.Fatalf("last page = %+v", last)
	}
	// an offset cursor can start a page at any row
	btExtRequest(t, s, http.MethodGet, path+"&cursor="+op.IntCursor(4), nil, http.StatusOK, &last)
	if len(last.Items) != 1 || last.Total != 5 {
		t.Fatalf("offset page = %+v", last)
	}
	for _, query := range []string{"limit=1001", "limit=-1", "cursor=abc", "sort_field=bogus", "sort_order=up"} {
		btExtRequest(t, s, http.MethodGet, path+"&"+query, nil, http.StatusBadRequest, nil)
	}
	var summary btOrderSummaryOut
	btExtRequest(t, s, http.MethodGet, fmt.Sprintf("bt_order_summary?task_id=%d", task.ID), nil, http.StatusOK, &summary)
	if summary.Data == nil {
		t.Fatal("summary is empty")
	}
	got := callMCP(t, mcpRegistry(s), mcp.Read, "get_backtest_orders", btOrdersIn{OrdersArgs: report.OrdersArgs{FilterArgs: report.FilterArgs{TaskID: task.ID}}, PageIn: op.PageIn{Limit: 2}})
	if got.Error != nil || got.Source.TaskID == nil || *got.Source.TaskID != task.ID || got.Source.NextCursor == nil {
		t.Fatalf("MCP page = %+v", got)
	}
	btExtRequest(t, s, http.MethodGet, "bt_orders?task_id=9999", nil, http.StatusNotFound, nil)
}
