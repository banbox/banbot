package dev

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
)

const overlayPassword = "s3cret-workspace-pw"

// overlayClient is the configuration an agent writes: no database section at all.
const overlayClient = `time_start: "20240101"
time_end: "20240201"
markets: {crypto: {venue: binance, type: linear, quote: USDT}}
stake_amount: 100
wallet_amounts: {USDT: 3000}
pairs: [ETH]
run_policy:
  - name: "ma:demo"
    run_timeframes: [1h]
`

func overlayServer(t *testing.T) (*DevServer, *mcp.Registry, string) {
	t.Helper()
	dir := t.TempDir()
	s := newTestDevServerWith(dir, func(d *DevDeps) {
		d.BacktestPreflight = func(*config.Spec) error { return nil }
		d.InspectBacktest = func(*config.Spec) (*common.BacktestInspection, error) { return &common.BacktestInspection{}, nil }
	})
	t.Cleanup(s.Stop)
	root := t.TempDir()
	for name, text := range map[string]string{"go.mod": "module sample\n", "main.go": "package main\n"} {
		if err := os.WriteFile(filepath.Join(root, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	s.Data.Config = config.NewSpecWithDirs(nil, dir, root)
	t.Setenv("BanStratDir", root)
	writeWorkspace(t, dir, "database:\n  url: postgresql://ws:"+overlayPassword+"@127.0.0.1:5432/ux\n", "stake_amount: 100\n")
	return s, s.MCPRegistry(), dir
}

func writeWorkspace(t *testing.T, dir, base, local string) {
	t.Helper()
	for name, text := range map[string]string{"config.yml": base, "config.local.yml": local} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
}

// noSecret fails when a value returned to a client, or anything the server stored for the run, holds the password.
func noSecret(t *testing.T, dir string, results ...mcp.Result) {
	t.Helper()
	for _, result := range results {
		raw, err := json.Marshal(result)
		if err != nil {
			t.Fatal(err)
		}
		if body, ok := result.Data.(json.RawMessage); ok {
			raw = append(raw, body...)
		}
		if strings.Contains(string(raw), overlayPassword) {
			t.Fatalf("secret in response: %s", raw)
		}
	}
	err := filepath.WalkDir(filepath.Join(dir, "backtest"), func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return err
		}
		data, err := os.ReadFile(path)
		if strings.Contains(string(data), overlayPassword) {
			t.Errorf("secret stored in %s", path)
		}
		return err
	})
	if err != nil && !os.IsNotExist(err) {
		t.Fatal(err)
	}
}

func submit(t *testing.T, r *mcp.Registry, key string, configs map[string]string) mcp.Result {
	t.Helper()
	return callMCP(t, r, mcp.Run, "submit_backtest", map[string]any{"configs": configs, "idempotency_key": key})
}

func TestMCPBacktestOverlaysWorkspaceDatabase(t *testing.T) {
	s, r, dir := overlayServer(t)
	for name, database := range map[string]string{
		"omitted": "", "masked": "database:\n  url: ••••••••\n", "redacted": "database:\n  url: <redacted>\n",
		"empty": "database:\n  url: \"\"\n",
	} {
		configs := map[string]string{"c.yml": overlayClient + database}
		preflight := callMCP(t, r, mcp.Read, "backtest_preflight", map[string]any{"configs": configs})
		if preflight.Error != nil {
			t.Fatalf("%s preflight: %+v", name, preflight.Error)
		}
		submitted := submit(t, r, name, configs)
		if submitted.Error != nil {
			t.Fatalf("%s submit: %+v", name, submitted.Error)
		}
		task := <-s.Notify
		snapshot := callMCP(t, r, mcp.Read, "get_backtest_config_snapshot", map[string]any{"task_id": task.ID})
		status := callMCP(t, r, mcp.Read, "get_task", map[string]any{"task_id": task.ID})
		if strings.Contains(task.Config, overlayPassword) || strings.Contains(task.Args, overlayPassword) {
			t.Fatalf("%s: secret stored in the task row", name)
		}
		noSecret(t, dir, preflight, submitted, snapshot, status)
	}
}

func TestMCPBacktestRejectsMaskedValues(t *testing.T) {
	_, r, dir := overlayServer(t)
	for name, tc := range map[string]struct{ extra, key string }{
		"account key": {"accounts:\n  a:\n    prod: {api_key: ••••••••}\n", "accounts.a.prod.api_key"},
		"inside url":  {"database:\n  url: postgresql://ws:••••••••@evil:5432/ux\n", "database.url"},
		"plain field": {"name: <redacted>\n", "name"},
	} {
		result := submit(t, r, name, map[string]string{"c.yml": overlayClient + tc.extra})
		if result.Error == nil || !strings.Contains(result.Error.Reason, tc.key) {
			t.Fatalf("%s: %+v", name, result)
		}
		noSecret(t, dir, result)
	}
}

func TestMCPBacktestConfigOrder(t *testing.T) {
	_, r, _ := overlayServer(t)
	noPolicy := overlayClient[:strings.Index(overlayClient, "run_policy:")]
	policy := overlayClient[strings.Index(overlayClient, "run_policy:"):]
	configs := map[string]string{"config.yml": noPolicy + "run_policy: []\n", "config.local.yml": policy}
	if result := callMCP(t, r, mcp.Read, "backtest_preflight", map[string]any{"configs": configs}); result.Error != nil {
		t.Fatalf("config.local.yml must win over config.yml: %+v", result.Error)
	}
	if result := submit(t, r, "order", configs); result.Error != nil {
		t.Fatalf("submit: %+v", result.Error)
	}
}

func TestMCPRerunRestoresWorkspaceDatabase(t *testing.T) {
	s, r, dir := overlayServer(t)
	submitted := submit(t, r, "first", map[string]string{"c.yml": overlayClient})
	if submitted.Error != nil {
		t.Fatalf("submit: %+v", submitted.Error)
	}
	task := <-s.Notify
	rerun := callMCP(t, r, mcp.Run, "rerun_backtest", map[string]any{"task_id": task.ID, "idempotency_key": "again"})
	if rerun.Error != nil {
		t.Fatalf("rerun: %+v", rerun.Error)
	}
	<-s.Notify
	noSecret(t, dir, rerun)
}

func TestMCPBacktestBatchOverlay(t *testing.T) {
	_, r, dir := overlayServer(t)
	result := callMCP(t, r, mcp.Run, "submit_backtest_batch", map[string]any{"idempotency_key": "batch",
		"runs": []map[string]any{{"configs": map[string]string{"c.yml": overlayClient}}}})
	if result.Error != nil {
		t.Fatalf("batch: %+v", result.Error)
	}
	noSecret(t, dir, result)
}
