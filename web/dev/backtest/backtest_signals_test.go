package backtest

import (
	"fmt"
	"github.com/banbox/banbot/web/workspace/report"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz/orders"

	wtask "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

const signalsHeader = "{\"version\":1}\n"

func writeSignalsReport(t *testing.T, s *Handlers, dir, contents string) {
	t.Helper()
	path := filepath.Join(s.BacktestDir(), dir)
	if err := os.MkdirAll(path, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, orders.BacktestSignalsFile), []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}

func TestBacktestSignalsHTTPAndMCP(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	task := btExtAddTask(t, s, ormu.AddTaskParams{
		Path: "separate", Status: ormu.BtStatusDone,
		Info: `{"separate":true,"reportPaths":["separate/policy_1","separate/policy_2"]}`,
	})
	const signal = `{"kind":"signal","symbol":"BTC/USDT","timeframe":"1m","strategy":"test","account":"sim","direction":"long","action":"entry","reason":"cross","status":"accepted","time_ms":100,"bar_ms":90,"order_ids":["1"]}`
	const fill = `{"kind":"fill","symbol":"BTC/USDT","timeframe":"1m","strategy":"test","account":"sim","direction":"long","action":"entry","time_ms":110,"order_ids":["1"],"price":3.5,"amount":2}`
	const after = `{"kind":"signal","symbol":"BTC/USDT","timeframe":"1m","direction":"long","action":"exit","status":"rejected","time_ms":120}`
	unmatched := strings.Replace(fill, "1m", "5m", 1) + "\n" + strings.Replace(fill, "BTC/USDT", "ETH/USDT", 1)
	writeSignalsReport(t, s, "separate/policy_2", signalsHeader+signal+"\n"+unmatched+"\n"+fill+"\n"+after)

	path := fmt.Sprintf("bt_signals?task_id=%d&symbol=BTC%%2FUSDT&timeframe=1m&start_ms=100&end_ms=120", task.ID)
	var first, second backtestSignalPage
	btExtRequest(t, s, http.MethodGet, path+"&limit=1", nil, http.StatusOK, &first)
	if !first.Available || first.Version != 1 || first.NextCursor == "" || len(first.Items) != 1 {
		t.Fatalf("first page = %+v", first)
	}
	row := first.Items[0]
	if row.Kind != "signal" || row.TimeMS != 100 || row.BarMS != 90 || row.Status != "accepted" || !reflect.DeepEqual(row.OrderIDs, []string{"1"}) {
		t.Fatalf("signal row = %+v", row)
	}
	btExtRequest(t, s, http.MethodGet, path+"&cursor="+first.NextCursor, nil, http.StatusOK, &second)
	if len(second.Items) != 1 || second.NextCursor != "" {
		t.Fatalf("second page = %+v", second)
	}
	row = second.Items[0]
	if row.Kind != "fill" || row.TimeMS != 110 || row.Price != 3.5 || row.Amount != 2 {
		t.Fatalf("fill row = %+v", row)
	}

	reg := mcpRegistry(s)
	args := btSignalsIn{SignalsArgs: report.SignalsArgs{TaskID: task.ID, Symbol: "BTC/USDT", Timeframe: "1m", StartMS: 100, EndMS: 120}, PageIn: op.PageIn{Limit: 1}}
	got := callMCP(t, reg, mcp.Read, "get_backtest_signals", args)
	if got.Error != nil || !reflect.DeepEqual(mustData[backtestSignalPage](t, got), first) || got.Source.NextCursor != first.NextCursor ||
		got.Source.TaskID == nil || *got.Source.TaskID != task.ID {
		t.Fatalf("MCP first page = %+v", got)
	}
	args.Cursor, args.Limit = first.NextCursor, 0
	got = callMCP(t, reg, mcp.Read, "get_backtest_signals", args)
	if got.Error != nil || !reflect.DeepEqual(mustData[backtestSignalPage](t, got), second) || got.Source.NextCursor != nil {
		t.Fatalf("MCP second page = %+v", got)
	}
}

func TestBacktestSignalsUnavailableAndInvalid(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	task := btExtAddTask(t, s, ormu.AddTaskParams{Path: "report", Status: ormu.BtStatusDone})
	path := fmt.Sprintf("bt_signals?task_id=%d", task.ID)
	var absent map[string]any
	btExtRequest(t, s, http.MethodGet, path, nil, http.StatusOK, &absent)
	if !reflect.DeepEqual(absent, map[string]any{"available": false, "items": []any{}}) {
		t.Fatalf("missing report = %#v", absent)
	}
	for _, test := range []struct {
		name, contents string
	}{
		{"empty", ""},
		{"missing version", "{}\n"},
		{"unsupported", "{\"version\":2}\n"},
		{"malformed row", signalsHeader + "{"},
		{"unknown kind", signalsHeader + "{}\n"},
		{"oversized line", signalsHeader + strings.Repeat(" ", 64<<10) + "\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			writeSignalsReport(t, s, task.Path, test.contents)
			btExtRequest(t, s, http.MethodGet, path, nil, http.StatusInternalServerError, nil)
		})
	}
	writeSignalsReport(t, s, task.Path, signalsHeader+`{"kind":"signal"}`+"\n")
	for _, query := range []string{"cursor=abc", "cursor=1", "cursor=" + op.IntCursor(1), "cursor=" + op.IntCursor(16), "cursor=" + op.IntCursor(9999), "start_ms=2&end_ms=1", "end_ms=-1", "limit=-1"} {
		btExtRequest(t, s, http.MethodGet, path+"&"+query, nil, http.StatusBadRequest, nil)
	}
	got := callMCP(t, mcpRegistry(s), mcp.Read, "get_backtest_signals", btSignalsIn{SignalsArgs: report.SignalsArgs{TaskID: task.ID}, PageIn: op.PageIn{Cursor: "16"}})
	if got.Error == nil || got.Error.Stage != "validation" || got.Error.Field != "cursor" {
		t.Fatalf("MCP invalid cursor = %+v", got)
	}
	btExtRequest(t, s, http.MethodGet, "bt_signals?task_id=0", nil, http.StatusBadRequest, nil)
	btExtRequest(t, s, http.MethodGet, "bt_signals?task_id=9999", nil, http.StatusNotFound, nil)
	cancelled := btExtAddTask(t, s, ormu.AddTaskParams{Path: "cancelled", Status: wtask.StatusCancelled})
	writeSignalsReport(t, s, cancelled.Path, signalsHeader)
	btExtRequest(t, s, http.MethodGet, fmt.Sprintf("bt_signals?task_id=%d", cancelled.ID), nil, http.StatusConflict, nil)
}
