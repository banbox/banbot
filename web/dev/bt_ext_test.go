package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
)

const btExtTestConfig = `markets: {crypto: {venue: binance, type: linear}}
time_start: '2024-01-01'
time_end: '2024-01-02'
wallet_amounts: {USDT: 10000}
base_currency: USDT
stake_amount: 10
database: {url: 'postgres://local/test'}
run_timeframes: [1m]
pairs: [BTC/USDT:USDT]
run_policy:
  - name: first
    params: {lookback: 5, risk: 0.1}
`

func btExtAddTask(t *testing.T, server *DevServer, params ormu.AddTaskParams) *ormu.Task {
	t.Helper()
	qu, conn, err := server.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	params.Mode = "backtest"
	task, addErr := qu.AddTask(context.Background(), params)
	if addErr != nil {
		t.Fatal(addErr)
	}
	return task
}

func btExtRequest(t *testing.T, s *DevServer, method, path string, body any, status int, out any) {
	t.Helper()
	app := newWebApp()
	s.RegAPI(app.Group("/api/dev"))
	var raw []byte
	if body != nil {
		var err error
		raw, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	req := httptest.NewRequest(method, "/api/dev/"+path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	rsp, err := app.Test(req, -1)
	if err != nil {
		t.Fatal(err)
	}
	defer rsp.Body.Close()
	if rsp.StatusCode != status {
		var errorBody bytes.Buffer
		_, _ = errorBody.ReadFrom(rsp.Body)
		t.Fatalf("%s %s returned %d, want %d: %s", method, path, rsp.StatusCode, status, errorBody.String())
	}
	if out != nil {
		if err := json.NewDecoder(rsp.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
}

func TestWPCancelQueuedBacktest(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(s.Stop)
	task := btExtAddTask(t, s, ormu.AddTaskParams{Path: "queued", Status: ormu.BtStatusInit, Info: `{"batchId":"batch-a","batchSize":2,"batchParams":{"lookback":5}}`})
	for range 2 {
		btExtRequest(t, s, http.MethodPost, "cancel_backtest", btTaskID{task.ID}, http.StatusOK, nil)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	if err := s.startBtCommand(cmd, task.ID); !errors.Is(err, errBacktestNotQueued) || cmd.Process != nil {
		t.Fatalf("cancelled queue item started: %v", err)
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Close()
	row, err := qu.GetTask(context.Background(), task.ID)
	if err != nil || row.Status != btStatusCancelled || !strings.Contains(row.Info, `"batchId":"batch-a"`) {
		t.Fatalf("expected cancelled task with batch metadata: %+v, %v", row, err)
	}
}

func TestWPCancelRunningBacktest(t *testing.T) {
	for _, mode := range []string{"interrupt", "ignore"} {
		t.Run(mode, func(t *testing.T) {
			if runtime.GOOS == "windows" && mode == "interrupt" {
				t.Skip("os.Process.Signal does not implement Interrupt on Windows")
			}
			s := newTestDevServer(t.TempDir())
			t.Cleanup(s.Stop)
			task := btExtAddTask(t, s, ormu.AddTaskParams{Path: "partial", Status: ormu.BtStatusInit, Config: btExtTestConfig})
			writeSeparateReport(t, filepath.Join(s.BacktestDir(), task.Path), 7)
			ready := filepath.Join(t.TempDir(), "ready")
			cmd := exec.Command(os.Args[0], "-test.run=^TestWPCancelTestProcess$")
			cmd.Env = append(os.Environ(), "BANBOT_BT_TEST_READY="+ready, "BANBOT_BT_TEST_SIGNAL="+mode)
			if err := s.startBtCommand(cmd, task.ID); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- cmd.Wait() }()
			t.Cleanup(func() { _ = cmd.Process.Kill() })
			for deadline := time.Now().Add(5 * time.Second); ; {
				if _, err := os.Stat(ready); err == nil {
					break
				}
				if time.Now().After(deadline) {
					t.Fatal("child never became ready")
				}
				time.Sleep(10 * time.Millisecond)
			}
			start := time.Now()
			btExtRequest(t, s, http.MethodPost, "cancel_backtest", btTaskID{task.ID}, http.StatusOK, nil)
			select {
			case err := <-done:
				if mode == "interrupt" && (err != nil || time.Since(start) >= btCancelGrace) {
					t.Fatalf("child did not handle interrupt: %v", err)
				}
				if mode == "ignore" && (err == nil || time.Since(start) < btCancelGrace) {
					t.Fatalf("expected force-kill after grace interval: %v", err)
				}
			case <-time.After(btCancelGrace + 2*time.Second):
				t.Fatal("cancelled child did not exit")
			}
			s.taskStatusCache[task.ID].forceKill.Stop()
			// A child can handle the interrupt and exit successfully after writing files.
			s.updateBtTaskResult(task, nil)
			if err := s.collectBtResults(); err != nil {
				t.Fatal(err)
			}
			var result struct{ Data struct{ Status int } }
			btExtRequest(t, s, http.MethodGet, fmt.Sprintf("backtest_snapshot?task_id=%d", task.ID), nil, http.StatusOK, &result)
			if result.Data.Status != btStatusCancelled {
				t.Fatalf("finalization replaced cancelled state: %d", result.Data.Status)
			}
			btExtRequest(t, s, http.MethodGet, fmt.Sprintf("bt_detail?task_id=%d", task.ID), nil, http.StatusConflict, nil)
		})
	}
}

func TestWPCancelTestProcess(t *testing.T) {
	path := os.Getenv("BANBOT_BT_TEST_READY")
	if path == "" {
		return
	}
	interrupt := make(chan os.Signal, 1)
	if os.Getenv("BANBOT_BT_TEST_SIGNAL") == "ignore" {
		signal.Ignore(os.Interrupt)
	} else {
		signal.Notify(interrupt, os.Interrupt)
	}
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	select {
	case <-interrupt:
	case <-time.After(20 * time.Second):
		t.Fatal("test child timed out")
	}
}

func TestWPRerunBacktestSnapshot(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(s.Stop)
	task := btExtAddTask(t, s, ormu.AddTaskParams{Path: "original", Status: ormu.BtStatusDone, Config: btExtTestConfig,
		Args: "-separate -out $backtest/original -prg uiPrg -no-default -config $backtest/original/config.yml"})
	btExtRequest(t, s, http.MethodPost, "rerun_backtest", btTaskID{task.ID}, http.StatusOK, nil)
	select {
	case rerun := <-s.notify:
		if rerun.ID == task.ID || rerun.Path == task.Path || rerun.Config != task.Config || rerun.Status != ormu.BtStatusInit {
			t.Fatalf("invalid rerun: %+v", rerun)
		}
		if want := strings.ReplaceAll(task.Args, "$backtest/original", "$backtest/"+rerun.Path); rerun.Args != want {
			t.Fatalf("rerun args = %q, want %q", rerun.Args, want)
		}
		raw, err := os.ReadFile(filepath.Join(s.BacktestDir(), rerun.Path, "config.yml"))
		if err != nil || string(raw) != task.Config {
			t.Fatalf("rerun snapshot differs: %v", err)
		}
	default:
		t.Fatal("rerun not queued")
	}
}

func TestWPBacktestGridBatch(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(s.Stop)
	body := map[string]any{"configs": map[string]string{"@config.yml": btExtTestConfig}, "paths": []string{"@config.yml"}}
	body["grid"] = map[string][]float64{"lookback": make([]float64, btGridLimit+1)}
	btExtRequest(t, s, http.MethodPost, "run_backtest_grid", body, http.StatusBadRequest, nil)
	body["grid"] = map[string][]any{"lookback": {nil}}
	btExtRequest(t, s, http.MethodPost, "run_backtest_grid", body, http.StatusBadRequest, nil)
	if len(s.notify) != 0 {
		t.Fatal("oversized grid queued tasks")
	}
	body["grid"] = map[string][]float64{"lookback": {5, 10}, "risk": {0.2, 0.4, 0.6}}
	var result struct {
		Data struct {
			BatchID string  `json:"batchId"`
			IDs     []int64 `json:"ids"`
		}
	}
	btExtRequest(t, s, http.MethodPost, "run_backtest_grid", body, http.StatusOK, &result)
	if len(result.Data.IDs) != 6 || len(s.notify) != 6 || result.Data.BatchID == "" {
		t.Fatalf("unexpected batch: %+v", result.Data)
	}
	seen := make(map[[2]float64]bool)
	for _, id := range result.Data.IDs {
		task := <-s.notify
		var batch btBatchInfo
		if err := json.Unmarshal([]byte(task.Info), &batch); err != nil || batch.BatchID != result.Data.BatchID || batch.BatchSize != 6 || task.ID != id {
			t.Fatalf("invalid batch metadata: %+v, %v", task, err)
		}
		if strings.Contains(task.Args, "lookback") || strings.Contains(task.Args, "risk") {
			t.Fatalf("grid parameters escaped into command arguments: %s", task.Args)
		}
		cfg, err := config.ParseUnifiedYAML([]byte(task.Config), "test.yml")
		if err != nil || !reflect.DeepEqual(cfg.RunPolicy[0].Params, batch.BatchParams) {
			t.Fatalf("invalid grid snapshot: %s, %v", task.Config, err)
		}
		seen[[2]float64{batch.BatchParams["lookback"], batch.BatchParams["risk"]}] = true
	}
	if len(seen) != 6 {
		t.Fatalf("grid did not produce distinct combinations: %v", seen)
	}
	var batch struct{ Data []int64 }
	btExtRequest(t, s, http.MethodGet, "backtest_batch?batch_id="+result.Data.BatchID, nil, http.StatusOK, &batch)
	if !reflect.DeepEqual(batch.Data, result.Data.IDs) {
		t.Fatalf("batch IDs = %v, want %v", batch.Data, result.Data.IDs)
	}
}

func TestWPCompareMissingBacktestMetrics(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(s.Stop)
	writeSeparateReport(t, filepath.Join(s.BacktestDir(), "complete"), 0)
	complete := btExtAddTask(t, s, ormu.AddTaskParams{Path: "complete", Status: ormu.BtStatusDone, Config: btExtTestConfig})
	writeSeparateReport(t, filepath.Join(s.BacktestDir(), "cancelled"), 99)
	cancelled := btExtAddTask(t, s, ormu.AddTaskParams{Path: "cancelled", Status: btStatusCancelled, Config: strings.Replace(btExtTestConfig, "lookback: 5", "lookback: 10", 1)})
	var result struct {
		Data struct {
			Tasks       []btCompareRow
			Differences []string
		}
	}
	btExtRequest(t, s, http.MethodGet, fmt.Sprintf("compare_metrics?ids=%d,%d", complete.ID, cancelled.ID), nil, http.StatusOK, &result)
	rows := result.Data.Tasks
	if len(rows) != 2 || rows[0].Metrics["orderNum"] == nil || *rows[0].Metrics["orderNum"] != 0 || rows[0].Metrics["sharpe"] != nil || !rows[0].HasAssets {
		t.Fatalf("zero and missing metrics not distinguished: %+v", rows)
	}
	if rows[1].Metrics["orderNum"] != nil || rows[1].HasAssets || !reflect.DeepEqual(result.Data.Differences, []string{"parameters"}) {
		t.Fatalf("partial metrics leaked or input diff missing: %+v", result.Data)
	}
	btExtRequest(t, s, http.MethodGet, fmt.Sprintf("compare_metrics?ids=%d,%d", complete.ID, complete.ID), nil, http.StatusBadRequest, nil)
}
