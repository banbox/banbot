package backtest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	wtask "github.com/banbox/banbot/web/workspace/task"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"

	"github.com/banbox/banbot/config"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

func TestBacktestLogReplayTimestamps(t *testing.T) {
	location, err := time.LoadLocation("America/New_York")
	if err != nil {
		t.Fatal(err)
	}
	encoder := config.NewDisplayLogEncoder(location)
	wall := time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)
	replay := time.Date(2020, 7, 1, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		message string
		fields  []zap.Field
		want    int64
	}{
		{"late derived leg", []zap.Field{zap.Int32("sid", 5), zap.Int64("time_ms", replay.UnixMilli())}, replay.UnixMilli()},
		{"runtime stake amount changed by stake_pct", []zap.Field{zap.Time("d", replay), zap.Float64("old", 2), zap.Float64("new", 3)}, replay.UnixMilli()},
		{"refreshed pairs at", []zap.Field{zap.String("date", "2020-07-01 08:00:00")}, replay.UnixMilli()},
		{"wallet BTC/USDT BOMB at 2020-07-01 08:00:00, exit", nil, replay.UnixMilli()},
		{"refreshed pairs at", []zap.Field{zap.String("date", "2020-11-01 01:30:00")}, 0},
		{"refreshed pairs at", []zap.Field{zap.String("date", "2020-03-08 02:30:00")}, 0},
		{"arbitrary message", []zap.Field{zap.Int64("time_ms", replay.UnixMilli())}, 0},
		{"complete", nil, 0},
	} {
		line, err := encoder.EncodeEntry(zapcore.Entry{Time: wall, Level: zapcore.InfoLevel, Message: tc.message,
			Caller: zapcore.EntryCaller{Defined: true, File: "opt/backtest.go", Line: 899}}, tc.fields)
		if err != nil {
			t.Fatal(err)
		}
		got := report.ReplayTime(line.Bytes(), location)
		if got != tc.want {
			t.Errorf("%q: got %d, want %d", line.String(), got, tc.want)
		}
		line.Free()
	}
	for _, message := range []string{
		"refreshed pairs at date=2020-07-01 12:00:00",
		"stake amount changed by stake_pct d=2020/07/01 12:00:00.000 old=2 new=3",
	} {
		legacy := "2026/12/05 12:00:00.000 INFO " + message
		if got := report.ReplayTime([]byte(legacy), location); got != replay.UnixMilli() {
			t.Errorf("legacy %q: got %d, want %d", legacy, got, replay.UnixMilli())
		}
		modern := "2026/12/05 07:00:00.000 -05:00 INFO " + message
		if got := report.ReplayTime([]byte(modern), nil); got != 0 {
			t.Errorf("modern %q without a saved timezone: got %d, want 0", modern, got)
		}
	}
}

func TestBacktestLogPageBounds(t *testing.T) {
	file, err := os.CreateTemp(t.TempDir(), "out.log")
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	match := "2026/12/05 12:00:00.000 INFO late derived leg sid=5 time_ms=100\n"
	padding := strings.Repeat("x", 4*(report.LogPageBytes+report.LogLineLookback)) + "\n"
	if _, err := file.WriteString(match + padding + match); err != nil {
		t.Fatal(err)
	}
	raw, err := report.ReadLogPage(file, report.LogQuery{Limit: 1 << 40}, nil)
	if err != nil || len(raw.Data) != report.LogPageBytes {
		t.Fatalf("raw page length %d: %v", len(raw.Data), err)
	}
	args := report.LogQuery{StartMS: 100, EndMS: 101, Limit: 1 << 40}
	previous := int64(len(match + padding + match))
	pages, count := 0, 0
	for previous > 0 && pages < 20 {
		page, err := report.ReadLogPage(file, args, nil)
		if err != nil || page.Start >= previous || previous-page.Start > report.LogPageBytes+report.LogLineLookback {
			t.Fatalf("page from %d: %+v (%v)", previous, page, err)
		}
		if page.Data == match && page.Status == "ok" {
			count++
		} else if page.Data != "" || page.Status != "unparseable" {
			t.Fatalf("unexpected oversized line page: %+v", page)
		}
		pages++
		previous, args.End = page.Start, page.Start
	}
	if count != 2 || previous != 0 {
		t.Fatalf("read %d matches in %d pages, stopped at %d", count, pages, previous)
	}
}

func TestBacktestLogsRoute(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	queries, conn, connErr := s.Conn()
	if connErr != nil {
		t.Fatal(connErr)
	}
	task, err := queries.AddTask(t.Context(), ormu.AddTaskParams{
		Mode: "backtest", Path: "run", Status: ormu.BtStatusDone,
		Info:   `{"separate":true,"reportPaths":["run/policy_1"]}`,
		Config: "display_timezone: UTC\n",
	})
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	app := fiber.New()
	regAPI(s, app.Group("/api/dev"))
	baseURL := fmt.Sprintf("/api/dev/bt_logs?task_id=%d", task.ID)
	request := func(query string, status int) btLogOut {
		t.Helper()
		rsp, err := app.Test(httptest.NewRequest(http.MethodGet, baseURL+query, nil), -1)
		if err != nil {
			t.Fatal(err)
		}
		defer rsp.Body.Close()
		if rsp.StatusCode != status {
			t.Fatalf("query %s returned %d, want %d", query, rsp.StatusCode, status)
		}
		var page btLogOut
		if status == http.StatusOK {
			if err := json.NewDecoder(rsp.Body).Decode(&page); err != nil {
				t.Fatal(err)
			}
		}
		return page
	}
	if page := request("", http.StatusOK); page != (btLogOut{Data: "no logs", Status: "missing"}) {
		t.Fatalf("missing raw log: %+v", page)
	}
	if page := request("&start_ms=1", http.StatusOK); page != (btLogOut{Status: "missing"}) {
		t.Fatalf("missing filtered log: %+v", page)
	}
	dir := filepath.Join(s.BacktestDir(), "run")
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "out.log")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if page := request("&start_ms=1", http.StatusOK); page.Status != "empty" || page.NextCursor != "" {
		t.Fatalf("empty log: %+v", page)
	}
	if page := request("", http.StatusOK); page != (btLogOut{Status: "empty"}) {
		t.Fatalf("empty raw log: %+v", page)
	}
	entry := "2026/12/05 12:00:00.000 +00:00 INFO opt/backtest.go:899 refreshed pairs at date=2020-01-01 12:00:00\n"
	wall := "2026/12/05 12:00:01.000 +00:00 INFO opt/backtest.go:900 complete\n"
	if err := os.WriteFile(path, []byte(entry+wall), 0600); err != nil {
		t.Fatal(err)
	}
	if page := request("&limit=8", http.StatusOK); page.Data != wall[len(wall)-8:] || page.NextCursor != op.IntCursor(int64(len(entry+wall)-8)) {
		t.Fatalf("raw tail: %+v", page)
	}
	start := time.Date(2020, 1, 1, 12, 0, 0, 0, time.UTC).UnixMilli()
	window := fmt.Sprintf("&start_ms=%d&end_ms=%d&limit=8", start, start+1)
	page := request(window, http.StatusOK)
	if page.Status != "unparseable" || page.NextCursor != op.IntCursor(int64(len(entry))) || page.Data != "" {
		t.Fatalf("wall-clock page: %+v", page)
	}
	if older := request(fmt.Sprintf("%s&cursor=%s", window, page.NextCursor), http.StatusOK); older != (btLogOut{Data: entry, Status: "ok"}) {
		t.Fatalf("older log page: %+v", older)
	}
	if page := request(fmt.Sprintf("&end_ms=%d", start), http.StatusOK); page != (btLogOut{Status: "no_match"}) {
		t.Fatalf("exclusive end: %+v", page)
	}
	request("&start_ms=10&end_ms=9", http.StatusBadRequest)
	request("&end_ms=-1", http.StatusBadRequest)

	// A stored report can never use out.log to read a sibling task's data.
	other := filepath.Join(s.BacktestDir(), "other.log")
	if err := os.WriteFile(other, []byte("private log"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("../other.log", path); err != nil {
		t.Fatal(err)
	}
	request("&start_ms=1", http.StatusInternalServerError)
}

func TestFailedBacktestLogsShowCommandErrorAlongsideReportLog(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	queries, conn, connErr := s.Conn()
	if connErr != nil {
		t.Fatal(connErr)
	}
	task, err := queries.AddTask(t.Context(), ormu.AddTaskParams{
		Mode: "backtest", Path: "failed", Status: ormu.BtStatusFail,
	})
	conn.Close()
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(s.BacktestDir(), task.Path)
	if err := os.MkdirAll(dir, 0700); err != nil {
		t.Fatal(err)
	}
	reportLine := "2026/12/06 06:56:40.000 INFO refreshed pairs at date=2025-01-01 12:00:00\n"
	if err := os.WriteFile(filepath.Join(dir, "out.log"), []byte(reportLine), 0600); err != nil {
		t.Fatal(err)
	}
	const failure = "strategy not found: ma:demo"
	wtask.RecordFailureLog(s.DataDir(), task, "Error: [BadConfig] "+failure+" token=private-value\n")
	if log, _ := wtask.ResearchLog(s.DataDir(), task); !strings.Contains(log, failure) || strings.Contains(log, "private-value") {
		t.Errorf("task center log = %q", log)
	}
	lines, _, err := s.Reports().SearchLog(task, failure, 0, 8192)
	if err != nil || len(lines) != 1 || !strings.Contains(lines[0], "token=[redacted]") {
		t.Errorf("MCP log = %v, error = %v", lines, err)
	}
	app := fiber.New()
	regAPI(s, app.Group("/api/dev"))
	for _, check := range []struct{ query, want string }{
		{"", failure},
		{"&start_ms=1735689600000", reportLine},
	} {
		url := fmt.Sprintf("/api/dev/bt_logs?task_id=%d%s", task.ID, check.query)
		resp, err := app.Test(httptest.NewRequest(http.MethodGet, url, nil), -1)
		if err != nil {
			t.Fatal(err)
		}
		var page btLogOut
		decodeErr := json.NewDecoder(resp.Body).Decode(&page)
		resp.Body.Close()
		if decodeErr != nil || resp.StatusCode != http.StatusOK || !strings.Contains(page.Data, check.want) || strings.Contains(page.Data, "private-value") {
			t.Errorf("GET %s = %d, %+v, decode error %v", url, resp.StatusCode, page, decodeErr)
		}
	}
}
