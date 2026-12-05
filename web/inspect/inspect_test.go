package inspect

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestParseTargetBoundaries(t *testing.T) {
	const valid = `nodes:
  - id: local
    origin: http://127.0.0.1:8000
    account: reader
    token_env: NODE_TOKEN
    results_dir: /var/lib/inspector
    disk_path: /var/log/robot
    series:
      - sid: 1
        timeframe: 1m
`
	cfg, err := Parse([]byte(valid))
	if err != nil || cfg.Nodes[0].Series[0].Period != time.Minute || cfg.Nodes[0].Series[0].Bars != 20 {
		t.Fatalf("defaults: %v %+v", err, cfg)
	}
	for _, mutation := range []struct{ old, new string }{
		{"http://127.0.0.1:8000", "http://example.com"},
		{"http://127.0.0.1:8000", "https://example.com"},
		{"http://127.0.0.1:8000", "http://127.0.0.1:8000/api/../api"},
		{"http://127.0.0.1:8000", "http://127.0.0.1:8000?forward=https://example.com"},
		{"http://127.0.0.1:8000", "http://user:secret@127.0.0.1:8000"},
		{"NODE_TOKEN", "'NODE_TOKEN; touch /tmp/injected'"},
		{"reader", "\"reader\\r\\nX-Account: victim\""},
		{"/var/lib/inspector", "/var/lib/../inspector"},
		{"timeframe: 1m", "timeframe: '1m; curl example.com'"},
		{"sid: 1", "command: id"},
	} {
		if _, err := Parse([]byte(strings.Replace(valid, mutation.old, mutation.new, 1))); err == nil {
			t.Errorf("accepted invalid setting %q", mutation.new)
		}
	}
}

func TestRunnerDoesNotFollowRedirect(t *testing.T) {
	var contacted atomic.Bool
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		contacted.Store(true)
	}))
	defer destination.Close()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodGet || req.URL.Path != "/api/bot/exec_status" ||
			req.Header.Get("X-Account") != "desk" || req.Header.Get("X-Authorization") != "Bearer aaa.bbb.ccc" {
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
		}
		http.Redirect(w, req, destination.URL, http.StatusTemporaryRedirect)
	}))
	defer server.Close()

	dir := t.TempDir()
	t.Setenv("TEST_INSPECT_JWT", "aaa.bbb.ccc")
	cfg, err := Parse(fmt.Appendf(nil, "nodes: [{id: node, origin: %s, account: desk, token_env: TEST_INSPECT_JWT, results_dir: %q}]", server.URL, dir))
	if err != nil {
		t.Fatal(err)
	}
	runner, err := NewRunner(cfg, Options{})
	if err != nil {
		t.Fatal(err)
	}
	if err := runner.Run(context.Background(), true); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(dir, ResultFilename("desk")))
	if err != nil || !strings.Contains(string(raw), "node_unreachable") ||
		strings.Contains(string(raw), "aaa.bbb.ccc") || contacted.Load() {
		t.Fatalf("unexpected result %q (%v), redirect contacted=%t", raw, err, contacted.Load())
	}
}

func TestNotificationDedupAndSilence(t *testing.T) {
	now := time.Now().UTC()
	node := Node{ID: "one", Account: "desk&qa", Origin: "https://bot.example", SilenceUntil: now.Add(time.Minute), ResultsDir: t.TempDir()}
	var alerts []Alert
	notify := func(node Node, report Report) {
		t.Helper()
		r := Runner{config: Config{RepeatAfter: time.Hour}, options: Options{Notify: func(a Alert) { alerts = append(alerts, a) }}}
		if err := r.notify(node, report); err != nil {
			t.Fatal(err)
		}
	}
	report := Report{SnapshotAt: now}
	report.add("order_pending", 1, false)
	notify(node, report)
	if len(alerts) != 0 {
		t.Fatal("silenced finding generated a notification")
	}
	report.SnapshotAt = node.SilenceUntil
	notify(node, report)
	notify(node, report)
	other := node
	other.ID = "two"
	notify(other, report)
	if len(alerts) != 2 || alerts[0].Link != "https://bot.example/dash/inspect?account=desk%26qa" ||
		alerts[0].Account != node.Account || alerts[0].Node != node.ID || !alerts[0].SnapshotAt.Equal(report.SnapshotAt) {
		t.Fatalf("dedup, scope or link mismatch: %+v", alerts)
	}
	unavailable := Report{SnapshotAt: report.SnapshotAt.Add(time.Second)}
	unavailable.add("order_pending", 1, true)
	notify(node, unavailable)
	notify(node, report)
	if len(alerts) != 2 {
		t.Fatal("lost evidence re-armed the notification")
	}
	notify(node, Report{SnapshotAt: report.SnapshotAt.Add(2 * time.Second)})
	report.SnapshotAt = report.SnapshotAt.Add(3 * time.Second)
	notify(node, report)
	report.SnapshotAt = report.SnapshotAt.Add(time.Hour)
	notify(node, report)
	if len(alerts) != 4 {
		t.Fatalf("expected alert after recovery and one repeat: %+v", alerts)
	}
	otherAccount := node
	otherAccount.Account = "ops"
	notify(otherAccount, report)
	if len(alerts) != 5 || alerts[4].Account != "ops" {
		t.Fatalf("expected separate alert state by account: %+v", alerts)
	}
}
