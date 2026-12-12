package dev

import (
	"bytes"
	"context"
	"encoding/json"
	"github.com/banbox/banbot/rtenv"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/strat"
	"github.com/gofiber/fiber/v2"
)

const optimizeTestConfig = `markets: {crypto: {venue: binance, type: linear}}
time_start: '2024-01-01'
time_end: '2024-01-02'
wallet_amounts: {USDT: 10000}
base_currency: USDT
stake_amount: 10
database: {url: 'postgres://local/test'}
run_timeframes: [1m]
pairs: [BTC/USDT:USDT]
run_policy:
  - name: wp2_test_strategy
`

func optimizeTestServer(t *testing.T) (*DevServer, *fiber.App) {
	t.Helper()
	strat.RegisterStrategy("wp2_test_strategy", func(pol *config.RunPolicyConfig) *strat.TradeStrat {
		pol.DefInt("lookback", 3, core.PUniform(1, 8))
		return &strat.TradeStrat{}
	})
	server := newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, t.TempDir(), "")},
	}})
	t.Cleanup(func() { server.Stop(); server.Join() })
	app := newWebApp()
	server.regOptimizeAPI(app.Group("/api/dev"))
	return server, app
}

func optimizeTestRequest(t *testing.T, app *fiber.App, method, path string, data any, status int, out any) {
	t.Helper()
	raw, err := json.Marshal(data)
	if err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(method, "/api/dev/"+path, bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	res, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	if res.StatusCode != status {
		body, _ := io.ReadAll(res.Body)
		t.Fatalf("%s: status=%d want=%d: %s", path, res.StatusCode, status, body)
	}
	if out != nil {
		if err := json.NewDecoder(res.Body).Decode(out); err != nil {
			t.Fatal(err)
		}
	}
}

func TestOptimizeSubmitGridAndReadProgress(t *testing.T) {
	server, app := optimizeTestServer(t)
	input := OptimizeRequest{Sampler: "grid", IdempotencyKey: "sample", ReviewPeriod: "12h", RunPeriod: "6h",
		Configs:    map[string]string{"@config.yml": optimizeTestConfig},
		Parameters: map[string]opt.TrialParameter{"lookback": {Values: []float64{2, 4}}}}
	var submit struct {
		Data struct {
			TaskID int64 `json:"task_id"`
		} `json:"data"`
	}
	optimizeTestRequest(t, app, http.MethodPost, "run_optimize", input, 200, &submit)
	id := submit.Data.TaskID
	optimizeTestRequest(t, app, http.MethodPost, "run_optimize", input, 200, &submit)
	if id <= 0 || id != submit.Data.TaskID {
		t.Fatalf("retry returned %d, initial id=%d", submit.Data.TaskID, id)
	}
	task, err := server.getOptimizeTask(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	var launch optimizeLaunch
	if err := json.Unmarshal([]byte(task.Args), &launch); err != nil || launch.Expected != 4 || launch.Args[0] != "bt-opt" {
		t.Fatalf("launch=%+v, err=%v", launch, err)
	}
	dir, err := server.optimizeDir(task)
	if err != nil {
		t.Fatal(err)
	}
	_, conn, connErr := server.Conn()
	if connErr != nil {
		t.Fatal(connErr)
	}
	if _, err := conn.Exec("UPDATE task SET status=? WHERE id=?", ormu.BtStatusRunning, id); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	path := filepath.Join(dir, optimizeResultsDir, "opt_2024.log"+opt.TrialFileSuffix)
	rows := "{\"id\":\"abcdefghijkl\",\"status\":\"ok\"}\n{\"id\":\"mnopqrstuvwx\",\"status\":\"failed\"}\n{\"id\":"
	if err := os.WriteFile(path, []byte(rows), 0600); err != nil {
		t.Fatal(err)
	}
	result, err := server.GetOptimizeTrials(context.Background(), id)
	if err != nil || len(result.Trials) != 2 || result.Trials[1].Status != "failed" || result.Task.Progress != 0.5 {
		t.Fatalf("results=%+v err=%v", result, err)
	}
	optimizeTestRequest(t, app, http.MethodGet, "opt_trial_detail?id=1&trial=..%2Fconfig", nil, 400, nil)
	if err := os.Mkdir(filepath.Join(dir, optimizeResultsDir, "detail"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(dir, "config.yml"), filepath.Join(dir, optimizeResultsDir, "detail", "abcdefghijkl.json")); err != nil {
		t.Fatal(err)
	}
	optimizeTestRequest(t, app, http.MethodGet, "opt_trial_detail?id=1&trial=abcdefghijkl", nil, 404, nil)
	task.Path = "../outside"
	if _, err := server.optimizeDir(task); err == nil {
		t.Fatal("accepted escaped task directory")
	}
}

func TestOptimizeInvalidYAMLReportsConfigErrorWithoutStack(t *testing.T) {
	_, app := optimizeTestServer(t)
	req := httptest.NewRequest(http.MethodPost, "/api/dev/run_optimize",
		strings.NewReader(`{"configs":{"@config.yml":"bt_no_kline_download: false\n"}}`))
	req.Header.Set("Content-Type", "application/json")
	res, err := app.Test(req)
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	body, err := io.ReadAll(res.Body)
	if err != nil {
		t.Fatal(err)
	}
	message := string(body)
	if res.StatusCode != http.StatusBadRequest || !strings.Contains(message, "time_start") || strings.Contains(message, "run_spec.go") {
		t.Fatalf("status=%d configuration diagnostic=%q", res.StatusCode, message)
	}
}

func TestOptimizeCancelQueuedAndRunning(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("the test uses a POSIX subprocess")
	}
	server, app := optimizeTestServer(t)
	input := OptimizeRequest{Sampler: "random", Configs: map[string]string{"@config.yml": optimizeTestConfig}}
	queued, err := server.SubmitOptimize(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	optimizeTestRequest(t, app, http.MethodPost, "cancel_optimize", map[string]int64{"id": queued}, 200, nil)
	running, err := server.SubmitOptimize(context.Background(), input)
	if err != nil {
		t.Fatal(err)
	}
	_, conn, connErr := server.Conn()
	if connErr != nil {
		t.Fatal(connErr)
	}
	if _, err := conn.Exec("UPDATE task SET status=? WHERE id=?", ormu.BtStatusRunning, running); err != nil {
		t.Fatal(err)
	}
	conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, "sh", "-c", "sleep 60 & wait")
	configureOptimizeProcess(cmd)
	if err := server.startOptimizeCommand(running, cmd); err != nil {
		t.Fatal(err)
	}
	optimizeTestRequest(t, app, http.MethodPost, "cancel_optimize", map[string]int64{"id": running}, 200, nil)
	err = cmd.Wait()
	if err == nil || ctx.Err() != nil {
		t.Fatalf("cancellation did not terminate the process promptly: %v, context=%v", err, ctx.Err())
	}
	server.finishOptimize(running, err)
	for _, id := range []int64{queued, running} {
		task, err := server.getOptimizeTask(context.Background(), id)
		if err != nil || task.Status != btStatusCancelled {
			t.Fatalf("task=%+v err=%v", task, err)
		}
	}
}

func TestOptimizeCommandPreservesPathsWithSpaces(t *testing.T) {
	server, _ := optimizeTestServer(t)
	dir := filepath.Join(t.TempDir(), "with spaces")
	cmd, err := server.newOptimizeCommand("banbot", dir, optimizeLaunch{Args: []string{"optimize"}})
	if err != nil {
		t.Fatal(err)
	}
	want := filepath.Join(dir, "config.yml")
	if cmd.Args[3] != want || !strings.Contains(strings.Join(cmd.Env, "\n"), opt.WorkbenchEnv+"=") {
		t.Fatalf("unexpected arguments: %q", cmd.Args)
	}
}
