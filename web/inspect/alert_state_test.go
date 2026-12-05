package inspect

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestAlertStateAcrossRunnerRestart(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/api/bot/exec_status":
			fmt.Fprint(w, `{"health":{"market":{"state":"stalled"}}}`)
		case "/api/bot/remote_audit":
			fmt.Fprint(w, `{"dropped":3}`)
		case "/api/bot/log":
			fmt.Fprint(w, `{"data":"log","start":0}`)
		default:
			t.Errorf("unexpected path %q", req.URL.Path)
			http.NotFound(w, req)
		}
	}))
	defer server.Close()
	t.Setenv("TEST_INSPECT_STATE_JWT", "aaa.bbb.ccc")
	dir := t.TempDir()
	cfg, err := Parse(fmt.Appendf(nil, "nodes: [{id: node, origin: %s, account: desk, token_env: TEST_INSPECT_STATE_JWT, results_dir: %q}]", server.URL, dir))
	if err != nil {
		t.Fatal(err)
	}
	path := alertStatePath(cfg.Nodes[0])
	var alerts []Alert
	options := Options{Notify: func(a Alert) {
		sent, err := readAlertState(path)
		if err != nil || len(sent) != 2 || !sent[a.Code].Equal(a.SnapshotAt) {
			t.Errorf("batch not committed before callback: %v, %v", sent, err)
		}
		alerts = append(alerts, a)
	}}
	newRunner := func() *Runner {
		t.Helper()
		r, err := NewRunner(cfg, options)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(r.transport.CloseIdleConnections)
		return r
	}
	ctx := context.Background()
	if err := newRunner().Run(ctx, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) || len(alerts) != 0 {
		t.Fatalf("once touched alert state or notified: stat=%v, alerts=%v", err, alerts)
	}
	if err := newRunner().sweep(ctx, false); err != nil || len(alerts) != 2 {
		t.Fatalf("first sweep: err=%v, alerts=%v", err, alerts)
	}
	info, err := os.Stat(path)
	if err != nil || (runtime.GOOS != "windows" && info.Mode().Perm() != 0600) || info.Size() > maxAlertStateBytes {
		t.Fatalf("unexpected state file: info=%v, err=%v", info, err)
	}
	if err := newRunner().sweep(ctx, false); err != nil || len(alerts) != 2 {
		t.Fatalf("restart sweep: err=%v, alerts=%v", err, alerts)
	}

	corrupt := []byte("{")
	if err := os.WriteFile(path, corrupt, 0600); err != nil {
		t.Fatal(err)
	}
	reportPath := filepath.Join(dir, ResultFilename("desk"))
	if err := os.Remove(reportPath); err != nil {
		t.Fatal(err)
	}
	if err := newRunner().sweep(ctx, false); err == nil || len(alerts) != 2 {
		t.Fatalf("corrupt state sweep: err=%v, alerts=%v", err, alerts)
	}
	if _, err := os.Stat(reportPath); err != nil {
		t.Fatalf("snapshot not published: %v", err)
	}
	if err := newRunner().Run(ctx, true); err != nil {
		t.Fatalf("once must ignore corrupt state: %v", err)
	}
	if raw, err := os.ReadFile(path); err != nil || string(raw) != string(corrupt) || len(alerts) != 2 {
		t.Fatalf("corrupt state changed or notified: raw=%q, err=%v, alerts=%v", raw, err, alerts)
	}
}

func TestAlertStateExpiresDuringSilenceOrUnavailable(t *testing.T) {
	for _, unavailable := range []bool{false, true} {
		t.Run(fmt.Sprintf("unavailable=%t", unavailable), func(t *testing.T) {
			now := time.Now().UTC()
			node := Node{ID: "node", Account: "desk", ResultsDir: t.TempDir()}
			path := alertStatePath(node)
			const repeat = time.Hour
			stale := map[string]time.Time{"order_pending": now.Add(-repeat)}
			if err := writeAlertState(path, stale); err != nil {
				t.Fatal(err)
			}
			report := Report{SnapshotAt: now}
			report.add("order_pending", 1, unavailable)
			if !unavailable {
				node.SilenceUntil = now.Add(time.Minute)
			}
			r := Runner{config: Config{RepeatAfter: repeat}, options: Options{Notify: func(a Alert) {
				t.Errorf("unexpected alert: %+v", a)
			}}}
			if err := r.notify(node, report); err != nil {
				t.Fatal(err)
			}
			if sent, err := readAlertState(path); err != nil || len(sent) != 0 {
				t.Fatalf("expired state remained: %v, %v", sent, err)
			}
		})
	}
}

func TestAlertStateRejectsOversizedFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "state.json")
	raw := []byte("{}" + strings.Repeat(" ", maxAlertStateBytes-1))
	if err := os.WriteFile(path, raw, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := readAlertState(path); err == nil {
		t.Fatal("accepted oversized alert state")
	}
}

func TestAlertStateWriteFailures(t *testing.T) {
	dir := t.TempDir()
	node := Node{ID: "node", Account: "desk", ResultsDir: filepath.Join(dir, "missing")}
	var alerts []Alert
	r := Runner{config: Config{RepeatAfter: time.Hour}, options: Options{Notify: func(a Alert) { alerts = append(alerts, a) }}}
	report := Report{SnapshotAt: time.Now().UTC()}
	report.add("order_pending", 1, false)
	if err := r.notify(node, report); err == nil || len(alerts) != 0 {
		t.Fatalf("write failure dispatched alert: err=%v, alerts=%v", err, alerts)
	}
	if err := os.Mkdir(node.ResultsDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := r.notify(node, report); err != nil || len(alerts) != 1 {
		t.Fatalf("failed write must be retryable: err=%v, alerts=%v", err, alerts)
	}
	path := filepath.Join(dir, "directory")
	if err := os.Mkdir(path, 0700); err != nil {
		t.Fatal(err)
	}
	if err := writeAlertState(path, map[string]time.Time{}); err == nil {
		t.Fatal("replaced a directory")
	}
	entries, err := os.ReadDir(dir)
	if err != nil || len(entries) != 2 || entries[0].Name() != "directory" || !entries[0].IsDir() {
		t.Fatalf("failed rename altered destination or left temp file: %v, %v", entries, err)
	}
}
