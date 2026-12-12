package dev

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/mcp"
)

const signalsHeader = "{\"version\":1}\n"

func writeSignalsReport(t *testing.T, s *DevServer, dir, contents string) {
	t.Helper()
	path := filepath.Join(s.BacktestDir(), dir)
	if err := os.MkdirAll(path, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(path, biz.BacktestSignalsFile), []byte(contents), 0600); err != nil {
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

	reg := s.MCPRegistry()
	args := backtestSignalArgs{TaskID: task.ID, Symbol: "BTC/USDT", Timeframe: "1m", StartMS: 100, EndMS: 120, Limit: 1}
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

func TestBacktestSignalsBoundedScan(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	task := &ormu.Task{Path: "sparse", Status: ormu.BtStatusDone}
	nonmatch := `{"kind":"signal","symbol":"other","reason":"` + strings.Repeat("x", 9000) + "\"}\n"
	count := backtestSignalsScanBytes/len(nonmatch) + 10
	match := `{"kind":"fill","symbol":"target","time_ms":50}`
	writeSignalsReport(t, s, task.Path, signalsHeader+strings.Repeat(nonmatch, count)+match)
	args := backtestSignalArgs{Symbol: "target"}
	first, err := s.backtestSignals(t.Context(), task, args)
	wantCursor := fmt.Sprint(len(signalsHeader) + backtestSignalsScanBytes/len(nonmatch)*len(nonmatch))
	if err != nil || !first.Available || first.Items == nil || len(first.Items) != 0 || first.NextCursor != wantCursor {
		t.Fatalf("bounded sparse page = %+v, %v, want cursor %s", first, err, wantCursor)
	}
	args.Cursor = first.NextCursor
	last, err := s.backtestSignals(t.Context(), task, args)
	if err != nil || len(last.Items) != 1 || last.Items[0].Symbol != "target" || last.NextCursor != "" {
		t.Fatalf("resumed sparse page = %+v, %v", last, err)
	}

	writeSignalsReport(t, s, task.Path, signalsHeader+strings.Repeat(match+"\n", 501))
	first, err = s.backtestSignals(t.Context(), task, backtestSignalArgs{Limit: 99999})
	if err != nil || len(first.Items) != 500 || first.NextCursor == "" {
		t.Fatalf("count-capped page contains %d records, cursor %q, error %v", len(first.Items), first.NextCursor, err)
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
		{"oversized line", signalsHeader + strings.Repeat(" ", backtestSignalsLineBytes) + "\n"},
	} {
		t.Run(test.name, func(t *testing.T) {
			writeSignalsReport(t, s, task.Path, test.contents)
			btExtRequest(t, s, http.MethodGet, path, nil, http.StatusInternalServerError, nil)
		})
	}
	writeSignalsReport(t, s, task.Path, signalsHeader+`{"kind":"signal"}`+"\n")
	for _, query := range []string{"cursor=abc", "cursor=0", "cursor=1", "cursor=16", "cursor=9999", "start_ms=2&end_ms=1", "end_ms=-1", "limit=-1"} {
		btExtRequest(t, s, http.MethodGet, path+"&"+query, nil, http.StatusBadRequest, nil)
	}
	got := callMCP(t, s.MCPRegistry(), mcp.Read, "get_backtest_signals", backtestSignalArgs{TaskID: task.ID, Cursor: "16"})
	if got.Error == nil || got.Error.Stage != "validation" || got.Error.Field != "cursor" {
		t.Fatalf("MCP invalid cursor = %+v", got)
	}
	btExtRequest(t, s, http.MethodGet, "bt_signals?task_id=0", nil, http.StatusBadRequest, nil)
	btExtRequest(t, s, http.MethodGet, "bt_signals?task_id=9999", nil, http.StatusNotFound, nil)
	cancelled := btExtAddTask(t, s, ormu.AddTaskParams{Path: "cancelled", Status: btStatusCancelled})
	writeSignalsReport(t, s, cancelled.Path, signalsHeader)
	btExtRequest(t, s, http.MethodGet, fmt.Sprintf("bt_signals?task_id=%d", cancelled.ID), nil, http.StatusConflict, nil)
}

func TestBacktestSignalsRejectsReportSymlinkEscape(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	defer s.Stop()
	task := &ormu.Task{Path: "symlink", Status: ormu.BtStatusDone}
	writeSignalsReport(t, s, task.Path, signalsHeader)
	outside := filepath.Join(t.TempDir(), biz.BacktestSignalsFile)
	if err := os.WriteFile(outside, []byte(signalsHeader), 0600); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(s.BacktestDir(), task.Path, biz.BacktestSignalsFile)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, path); err != nil {
		t.Fatal(err)
	}
	if page, err := s.backtestSignals(t.Context(), task, backtestSignalArgs{}); err == nil {
		t.Fatalf("symlink escape returned %+v without error", page)
	}
}
