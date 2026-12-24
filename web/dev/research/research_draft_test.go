package research

import (
	"fmt"
	"github.com/banbox/banbot/web/workspace/optimize"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	dbt "github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/banbox/banexg"

	"github.com/banbox/banbot/orm/ormu"
)

func TestBacktestOptimizeDraftReadOnly(t *testing.T) {
	s, app := optimizeTestServer(t)
	ctx := t.Context()
	reportDir := filepath.Join(s.BacktestDir(), "draft-source")
	if err := os.MkdirAll(reportDir, 0700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(reportDir, "strat_source.go"), []byte("package example"), 0600); err != nil {
		t.Fatal(err)
	}
	const start, end = int64(1704067200123), int64(1704153600456)
	qu, conn, err := s.Conn()
	if err != nil {
		t.Fatal(err)
	}
	const dbURL = "postgres://test-user:database-pass@local/test"
	snapshot := strings.Replace(optimizeTestConfig, "postgres://local/test", dbURL, 1) + `
accounts:
  sample:
    venue: binance
    prod: {api_key: exchange-key, api_secret: exchange-secret}
llm_models:
  plain: {base_url: 'https://gateway.internal.test/v1'}
  sample:
    base_url: https://test-user:proxy-pass@example.test/v1
    payload:
      services: [{base_url: 'https://example.test/v1?auth=signature-value', private_key: nested-key}]
`
	task, addErr := qu.AddTask(ctx, ormu.AddTaskParams{Mode: "backtest", Path: "draft-source",
		Config: snapshot, StartAt: start, StopAt: end, Status: ormu.BtStatusDone})
	conn.Close()
	if addErr != nil {
		t.Fatal(addErr)
	}
	var response wresearch.DraftOut
	endpoint := fmt.Sprintf("bt_optimize_draft?task_id=%d", task.ID)
	optimizeTestRequest(t, app, http.MethodGet, endpoint, nil, 200, &response)
	source := response.Source
	if source.TaskID != task.ID || source.StartMS != start || source.EndMS != end ||
		source.ConfigFingerprint == nil || source.InputFingerprint == nil || source.StrategyVersion == nil ||
		source.DataSource.(map[string]any)["venues"] != "binance" || source.DataSource.(map[string]any)["markets"] != "crypto" {
		t.Fatalf("unexpected draft source: %+v", source)
	}
	for _, value := range []string{"2024-01-01T00:00:00.123Z", "2024-01-02T00:00:00.456Z",
		"wp2_test_strategy", "BTC/USDT:USDT", wresearch.Redaction} {
		if !strings.Contains(response.Config, value) {
			t.Errorf("draft omitted %q", value)
		}
	}
	secrets := []string{dbURL, "database-pass", "exchange-key", "exchange-secret", "proxy-pass", "signature-value", "nested-key", "gateway.internal"}
	for _, secret := range secrets {
		if strings.Contains(response.Config, secret) || strings.Contains(fmt.Sprint(source), secret) {
			t.Fatal("draft disclosed a fixture credential")
		}
	}
	optimizeTestRequest(t, app, http.MethodGet, "bt_optimize_draft?task_id=999999", nil, 404, nil)
	optimizeTestRequest(t, app, http.MethodGet, "bt_optimize_draft?task_id=0", nil, 400, nil)
	qu, conn, err = s.Conn()
	if err != nil {
		t.Fatal(err)
	}
	tasks, queryErr := qu.FindTasks(ctx, ormu.FindTasksParams{Mode: common.OptimizeMode, Limit: 1})
	conn.Close()
	if queryErr != nil || len(tasks) != 0 {
		t.Fatalf("reading a draft queued optimization: %v, %v", tasks, queryErr)
	}
	var submitted optimize.RunOut
	const configPath = "@config.yml"
	input := map[string]any{"source_task_id": task.ID, "paths": []string{configPath}}
	markerStart := strings.Index(response.Config, wresearch.Redaction)
	if markerStart < 0 {
		t.Fatal("draft has no credential marker")
	}
	markerEnd := markerStart + strings.Index(response.Config[markerStart:], ">") + 1
	marker := response.Config[markerStart:markerEnd]
	input["configs"] = map[string]string{configPath: strings.Replace(response.Config, "stake_amount: 10", "stake_amount: '"+marker+"'", 1)}
	optimizeTestRequest(t, app, http.MethodPost, "run_optimize", input, 400, nil)
	input["configs"] = map[string]string{configPath: strings.Replace(response.Config, "stake_amount: 10", "stake_amount: 25", 1)}
	optimizeTestRequest(t, app, http.MethodPost, "run_optimize", input, 200, &submitted)
	run, runErr := s.GetOptimizeTask(ctx, submitted.TaskID)
	if runErr != nil || run.StartAt != start || run.StopAt != end {
		t.Fatalf("submitted draft did not retain the time window: %+v, %v", run, runErr)
	}
	dir, runErr := s.OptimizeDir(run)
	if runErr != nil {
		t.Fatal(runErr)
	}
	stored, runErr := os.ReadFile(filepath.Join(dir, "config.yml"))
	if runErr != nil {
		t.Fatal(runErr)
	}
	if !strings.Contains(string(stored), "stake_amount: 25") || strings.Contains(string(stored), wresearch.Redaction) {
		t.Fatal("private optimization config lost the edit or retained redaction markers")
	}
	for _, secret := range secrets {
		if strings.Contains(string(stored), secret) {
			t.Fatalf("stored optimization config holds %s:\n%s", secret, stored)
		}
	}
}

func TestBacktestOptimizeDraftImportedWindow(t *testing.T) {
	snapshot := strings.Replace(optimizeTestConfig, "time_start: '2024-01-01'\ntime_end: '2024-01-02'",
		"timerange: '2024-01-01T02:00:00.123+02:00..2024-01-01T03:00:00.456+02:00'", 1)
	draft, start, end, err := wresearch.OptimizeDraft(snapshot, 0, 0, false)
	if err != nil || start != 1704067200123 || end != 1704070800456 || strings.Contains(string(draft), "timerange:") {
		t.Fatalf("imported window [%d, %d): %s, %v", start, end, draft, err)
	}
}

func TestOptimizeTrialDraftSourceIdentity(t *testing.T) {
	s, app := optimizeTestServer(t)
	regAPI(s, app.Group("/api/dev"))
	const secret = "trial-fixture-credential"
	local := strings.Replace(optimizeTestConfig, "postgres://local/test", "postgres://test:"+secret+"@localhost/db", 1)
	if err := os.WriteFile(filepath.Join(s.DataDir(), "config.yml"), []byte(local), 0600); err != nil {
		t.Fatal(err)
	}
	id, err := s.SubmitOptimize(t.Context(), optimize.Request{
		Configs: map[string]string{"@config.yml": strings.Replace(optimizeTestConfig, "postgres://local/test", "postgres://test:"+secret+"@localhost/db", 1)},
	})
	if err != nil {
		t.Fatal(err)
	}
	task, err := s.GetOptimizeTask(t.Context(), id)
	if err != nil {
		t.Fatal(err)
	}
	dir, err := s.OptimizeDir(task)
	if err != nil {
		t.Fatal(err)
	}
	const trial = `{"id":"abcdefghijkl","status":"ok","group":"1 · wp2_test_strategy/1m/BTC/USDT:USDT","start_ms":1704067200123,"end_ms":1704153600456,"params":{"lookback":4}}` + "\n"
	if err := os.WriteFile(filepath.Join(dir, common.OptimizeResultsDir, "opt_2024.log.trials.jsonl"), []byte(trial), 0600); err != nil {
		t.Fatal(err)
	}
	var response wresearch.TrialDraftOut
	optimizeTestRequest(t, app, http.MethodGet, fmt.Sprintf("opt_trial_draft?id=%d&trial=abcdefghijkl", id), nil, 200, &response)
	source := response.Source
	if source.TaskID != id || source.TrialID != "abcdefghijkl" || source.StartMS != 1704067200123 ||
		source.EndMS != 1704153600456 || source.ConfigFingerprint == nil || !response.Legacy ||
		!strings.Contains(response.Config, "lookback: 4") {
		t.Fatalf("unexpected trial draft: %+v", response)
	}
	if strings.Contains(response.Config, secret) || !strings.Contains(response.Config, "<backtest-secret:") {
		t.Fatal("trial response did not replace the saved credential with a reference")
	}
	var submission runBtOut
	optimizeTestRequest(t, app, http.MethodPost, "run_backtest", dbt.RunBacktestArgs{
		Configs: map[string]string{"@config.yml": strings.Replace(response.Config, "lookback: 4", "lookback: 5", 1)},
		Paths:   []string{"@config.yml"},
	}, 200, &submission)
	raw, err := os.ReadFile(filepath.Join(s.BacktestDir(), submission.Path, "config.yml"))
	if err != nil || strings.Contains(string(raw), secret) || !strings.Contains(string(raw), "lookback: 5") {
		t.Fatalf("stored submission kept a credential or lost the edit, read error: %v", err)
	}
}

func TestDataBacktestDraftSourceIdentity(t *testing.T) {
	s, app := optimizeTestServer(t)
	s.Data.Symbols = catalog.NewCatalogForVenue("binance")
	const pair = "ETH/USDT:USDT"
	if err := s.Data.Symbols.SetInstruments([]*orm.Instrument{{ID: 7, Scope: "binance", Kind: orm.KindPerp, Symbol: pair}}); err != nil {
		t.Fatal(err)
	}
	bindLabelledMarket(s, "crypto", fakeVenue("binance", banexg.MarketLinear))
	regAPI(s, app.Group("/api/dev"))
	const secret = "data-fixture-credential"
	config := strings.Replace(optimizeTestConfig, "postgres://local/test", "postgres://test:"+secret+"@localhost/db", 1)
	if err := os.WriteFile(filepath.Join(s.DataDir(), "config.yml"), []byte(config), 0600); err != nil {
		t.Fatal(err)
	}
	args := wresearch.DataDraftArgs{Paths: []string{"@config.yml"},
		SID: 7, Timeframe: "1m", StartMS: 1704067200123, EndMS: 1704153600456}
	var response wresearch.DraftOut
	optimizeTestRequest(t, app, http.MethodPost, "bt_data_draft", args, 200, &response)
	source := response.Source
	if source.SID != args.SID || source.Pair != pair || source.Timeframe != args.Timeframe ||
		source.StartMS != args.StartMS || source.EndMS != args.EndMS || !strings.Contains(response.Config, pair) {
		t.Fatalf("unexpected data range draft: %+v", response)
	}
	if strings.Contains(response.Config, secret) || !strings.Contains(response.Config, "<backtest-secret:") {
		t.Fatal("data response did not replace the workspace credential with a reference")
	}
	var submission btGridOut
	optimizeTestRequest(t, app, http.MethodPost, "run_backtest_grid", map[string]any{
		"configs": map[string]string{"@config.yml": response.Config}, "paths": []string{"@config.yml"},
		"grid": map[string][]float64{"lookback": {3}},
	}, 200, &submission)
	qu, conn, err := s.Conn()
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if len(submission.IDs) != 1 {
		t.Fatalf("expected one grid task, got %+v", submission)
	}
	task, taskErr := qu.GetTask(t.Context(), submission.IDs[0])
	if taskErr != nil || strings.Contains(task.Config, secret) || !strings.Contains(task.Config, pair) {
		t.Fatalf("grid task kept the credential or lost the data selection, lookup error: %v", taskErr)
	}
}
