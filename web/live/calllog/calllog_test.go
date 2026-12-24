package calllog

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/web/mcp"
)

func list(t *testing.T, l *Log, account string) []Entry {
	t.Helper()
	out, _, err := l.List(t.Context(), Filter{Account: account, Limit: 200})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// A stuck disk must not hold up a tool call: recording only ever queues or drops.
func TestRecordNeverBlocks(t *testing.T) {
	l := New(Options{Dir: t.TempDir()})
	t.Cleanup(l.Close)
	l.mu.Lock() // the writer cannot open the database
	start := time.Now()
	for range 3 * queueSize {
		l.Record(Entry{Account: "a", AtMS: time.Now().UnixMilli(), Tool: "x", Outcome: "ok"})
	}
	took := time.Since(start)
	l.mu.Unlock()
	if took > time.Second || l.Dropped() == 0 {
		t.Fatalf("took %v, dropped %d", took, l.Dropped())
	}
}

// A store that cannot be written loses records, counted, and keeps the writer alive.
func TestWriteFailureIsCountedAndSurvived(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, Filename)
	if err := os.Mkdir(path, 0o700); err != nil {
		t.Fatal(err)
	}
	l := New(Options{Dir: dir})
	t.Cleanup(l.Close)
	l.Record(Entry{Account: "a", AtMS: time.Now().UnixMilli(), Outcome: "ok"})
	for deadline := time.Now().Add(5 * time.Second); l.Dropped() == 0; time.Sleep(time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("loss not counted")
		}
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	l.Record(Entry{Account: "a", AtMS: time.Now().UnixMilli(), Outcome: "ok"})
	if got := list(t, l, "a"); len(got) != 1 {
		t.Fatalf("writer did not recover: %v", got)
	}
}

func TestCloseFlushesAndReopens(t *testing.T) {
	dir := t.TempDir()
	l := New(Options{Dir: dir})
	for range 200 {
		l.Record(Entry{Account: "a", AtMS: time.Now().UnixMilli(), Outcome: "ok"})
	}
	l.Close()
	l.Close()
	l.Record(Entry{Account: "a", AtMS: time.Now().UnixMilli(), Outcome: "ok"})
	info, err := os.Stat(filepath.Join(dir, Filename))
	if err != nil || info.Mode().Perm() != 0o600 {
		t.Fatalf("file: %v %v", info, err)
	}
	again := New(Options{Dir: dir})
	t.Cleanup(again.Close)
	if got := list(t, again, "a"); len(got) != 200 {
		t.Fatalf("flushed %d", len(got))
	}
}

func TestRetentionAndRowCapPerAccount(t *testing.T) {
	l := New(Options{Dir: t.TempDir(), RetentionDays: 2, MaxRows: 700})
	t.Cleanup(l.Close)
	now := time.Now().UnixMilli()
	old := time.Now().AddDate(0, 0, -3).UnixMilli()
	l.Record(Entry{Account: "a", AtMS: old, Tool: "expired", Outcome: "ok"})
	l.Record(Entry{Account: "b", AtMS: now, Tool: "keep", Outcome: "ok"})
	if got := list(t, l, "a"); len(got) != 0 {
		t.Fatalf("expired row shown: %v", got)
	}
	for i := range 1500 {
		l.Record(Entry{Account: "a", AtMS: now + int64(i), Outcome: "ok"})
		if i%500 == 499 {
			l.wait(t.Context())
		}
	}
	l.wait(t.Context())
	l.prune()
	db, err := l.open(false)
	if err != nil {
		t.Fatal(err)
	}
	for account, want := range map[string]int{"a": 700, "b": 1} {
		var n int
		var first int64
		if err := db.QueryRowContext(context.Background(), `SELECT count(*), min(at_ms) FROM mcp_calls WHERE account=?`, account).Scan(&n, &first); err != nil {
			t.Fatal(err)
		}
		if n != want || account == "a" && first != now+800 {
			t.Fatalf("%s: %d rows from %d", account, n, first-now)
		}
	}
	if l.Dropped() != 0 {
		t.Fatal("dropped", l.Dropped())
	}
}

func TestOptionsAreClamped(t *testing.T) {
	for _, tc := range []struct{ days, rows, wantDays, wantRows int }{
		{0, 0, 30, 20000}, {-1, -1, 30, 20000}, {9999, 1 << 30, 365, 200000}, {7, 10, 7, 10},
	} {
		l := New(Options{RetentionDays: tc.days, MaxRows: tc.rows})
		if l.opts.RetentionDays != tc.wantDays || l.opts.MaxRows != tc.wantRows {
			t.Errorf("%+v: %+v", tc, l.opts)
		}
	}
}

func TestStoredTextCarriesNoArgumentsSecretsOrPaths(t *testing.T) {
	args := json.RawMessage(`{"pair":"DOGE/USDT:USDT","note":{"v":["hunter-two"]},"order_id":424242}`)
	text := errorText(&mcp.ToolError{Code: mcp.CodeForbidden, Field: "pair", Reason: "pair DOGE/USDT:USDT of hunter-two, order 424242 " +
		"with bbk_abcdef and \"quoted\" at /home/me/secret.yml\u202e is not allowed\ngoroutine 1 [running]"}, args)
	for _, leak := range []string{"DOGE", "hunter", "424242", "bbk_", "quoted", "secret.yml", "goroutine", "\u202e"} {
		if strings.Contains(text, leak) {
			t.Errorf("%q in %q", leak, text)
		}
	}
	if !strings.Contains(text, "is not allowed") {
		t.Error("lost the reason:", text)
	}
	for _, code := range []string{mcp.CodeInvalidArgument, mcp.CodeInternal, mcp.CodeNotFound, mcp.CodeUnavailable} {
		if got := errorText(&mcp.ToolError{Code: code, Field: "arguments", Reason: "value hunter-two"}, args); got != "field: arguments" {
			t.Errorf("%s: %q", code, got)
		}
	}
	if got := clean("a\x00b\u2066c"+strings.Repeat("é", 100), 8); got != "abcééééé" {
		t.Errorf("clean: %q", got)
	}
	if got := toolName("a b<script>\n" + strings.Repeat("z", 100)); len(got) != maxToolRunes || strings.ContainsAny(got, " <>\n") {
		t.Errorf("tool name: %q", got)
	}
}
