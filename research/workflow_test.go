package research

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"
)

func newTestRun(t *testing.T, preset string) *Run {
	t.Helper()
	p, err := Preset(preset)
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(t.TempDir(), "run")
	err = InitContents(InitOptions{Dir: dir, Protocol: &p}, "source.pine", []byte("// source"),
		[]byte("database: {url: local}\nmarkets: {crypto: {venue: example}}\n"), []byte(`{"markets":{"BTC/USDT":{}}}`))
	if err != nil {
		t.Fatal(err)
	}
	r, err := OpenRun(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { r.Close() })
	return r
}

func stage(t *testing.T, r *Run, name, action, note string) {
	t.Helper()
	if _, err := r.Stage(context.Background(), name, action, note); err != nil {
		t.Fatal(err)
	}
}

func saveFixture(t *testing.T, r *Run, file, content string) {
	t.Helper()
	if err := r.root.MkdirAll(filepath.Dir(file), 0700); err != nil {
		t.Fatal(err)
	}
	if err := r.save(file, []byte(content)); err != nil {
		t.Fatal(err)
	}
}

func beginProbe(t *testing.T, r *Run) {
	t.Helper()
	stage(t, r, "conversion", "start", "")
	saveFixture(t, r, "conversion.md", "conversion")
	stage(t, r, "conversion", "done", "")
	stage(t, r, "compile", "start", "")
	saveFixture(t, r, "compile.log", "")
	saveFixture(t, r, "workspace/"+BinaryName(), "synthetic binary")
	stage(t, r, "compile", "done", "")
	stage(t, r, "backtest", "start", "")
}

func TestResearchStagesAndProtocol(t *testing.T) {
	r := newTestRun(t, "default")
	if _, err := r.Stage(context.Background(), "compile", "start", ""); err == nil {
		t.Fatal("stage order was not enforced")
	}
	stage(t, r, "conversion", "start", "")
	if _, err := r.Stage(context.Background(), "conversion", "done", ""); err == nil {
		t.Fatal("missing evidence accepted")
	}
	if _, err := r.Stage(context.Background(), "conversion", "blocked", "no source"); err == nil {
		t.Fatal("bare blocked reason accepted")
	}
	saveFixture(t, r, "conversion.md", "conversion")
	saveFixture(t, r, "report.md", "coverage")
	stage(t, r, "conversion", "blocked", "B1 absent options data")
	stage(t, r, "conversion", "reopen", "options data supplied")
	stage(t, r, "conversion", "done", "")
	p, _ := Preset("light")
	if _, err := r.SetProtocol(context.Background(), p, ""); err == nil {
		t.Fatal("revision with no reason accepted")
	}
	state, err := r.SetProtocol(context.Background(), p, "one probe requested")
	if err != nil || len(state.History) != 1 || !slices.Contains(state.Deviations, "stage_disabled:optimize") {
		t.Fatalf("revision: %+v, %v", state, err)
	}
	if _, err := r.Stage(context.Background(), "optimize", "start", ""); err == nil {
		t.Fatal("disabled stage accepted")
	}
}

func probeTrial() Trial {
	return Trial{"probe", "probe", map[string]any{
		"time_start": "2024-01-01", "time_end": "2024-02-01", "pairs": []string{"BTC/USDT"},
		"run_policy": []map[string]any{{"name": "Example", "run_timeframes": []string{"5m"}}},
	}}
}

func TestResearchProtocolScreenDeviations(t *testing.T) {
	r := newTestRun(t, "light")
	state, err := r.Protocol()
	if err != nil || !slices.Contains(state.Deviations, "screen_minimum_reduced") ||
		slices.Contains(state.Deviations, "timeframes_changed") {
		t.Fatalf("light deviations: %v, %v", state.Deviations, err)
	}
	withMergedLabel := state
	withMergedLabel.Deviations = slices.Clone(state.Deviations)
	withMergedLabel.Deviations[slices.Index(withMergedLabel.Deviations, "screen_minimum_reduced")] = "timeframes_changed"
	if err := r.saveJSON("protocol.json", withMergedLabel); err != nil {
		t.Fatal(err)
	}
	loaded, err := r.Protocol()
	if err != nil || !slices.Equal(loaded.Deviations, state.Deviations) {
		t.Fatalf("light deviations from merged label: %v, %v", loaded.Deviations, err)
	}
	p := loaded.Protocol
	p.Timeframes = []string{"5m"}
	for _, minimum := range []int{0, 1} {
		p.MinScreens = minimum
		got := protocolDeviations(p)
		if !slices.Contains(got, "timeframes_changed") || slices.Contains(got, "screen_minimum_reduced") != (minimum == 0) {
			t.Fatalf("changed candidates with minimum %d: %v", minimum, got)
		}
	}
}

type fakeBacktests struct {
	calls     int
	keys      []string
	task      BacktestTask
	taskErr   error
	submitErr error
	summary   json.RawMessage
}

func (f *fakeBacktests) Preflight(context.Context, BacktestInput, bool) (json.RawMessage, error) {
	return json.RawMessage(`{"data":{"data_checked":true}}`), nil
}

func (f *fakeBacktests) Submit(_ context.Context, _ BacktestInput, key string) (int64, error) {
	f.calls++
	f.keys = append(f.keys, key)
	return f.task.ID, f.submitErr
}

func (f *fakeBacktests) Task(context.Context, int64) (BacktestTask, error) { return f.task, f.taskErr }
func (f *fakeBacktests) Summary(context.Context, int64) (json.RawMessage, error) {
	return f.summary, nil
}

func assertProgress(t *testing.T, r *Run, f *fakeBacktests, want string) {
	t.Helper()
	p, err := r.Advance(t.Context(), f, false)
	if err != nil || p.Status != want {
		t.Fatalf("want %s, got %+v, %v", want, p, err)
	}
}

func TestResearchAdvanceResume(t *testing.T) {
	r := newTestRun(t, "light")
	beginProbe(t, r)
	if _, err := r.Plan(context.Background(), MatrixPlan{Trials: []Trial{probeTrial()}}); err != nil {
		t.Fatal(err)
	}
	f := &fakeBacktests{task: BacktestTask{ID: 1}, submitErr: context.DeadlineExceeded}
	assertProgress(t, r, f, "timeout")
	withdraw := MatrixPlan{Withdraw: &PlannedTrialWithdrawal{ID: "probe", Reason: "reduce trials"}}
	if _, err := r.Plan(context.Background(), withdraw); err == nil || !strings.Contains(err.Error(), "trial artifacts") {
		t.Fatalf("withdrawal accepted an interrupted submission: %v", err)
	}
	f.submitErr = nil
	assertProgress(t, r, f, "submitted")
	if _, err := r.Plan(context.Background(), withdraw); err == nil || !strings.Contains(err.Error(), "trial artifacts") {
		t.Fatalf("withdrawal accepted a submitted trial: %v", err)
	}
	if f.calls != 2 || f.keys[0] != f.keys[1] {
		t.Fatalf("resubmitted with different key: %v", f.keys)
	}
	assertProgress(t, r, f, "running")
	f.taskErr = context.DeadlineExceeded
	assertProgress(t, r, f, "timeout")
	f.taskErr, f.task.Terminal, f.task.Status = nil, true, 4
	assertProgress(t, r, f, "failed")
	altered := probeTrial()
	altered.Config["time_end"] = "2024-03-01"
	if _, err := r.Plan(context.Background(), MatrixPlan{Trials: []Trial{altered}}); err == nil {
		t.Fatal("trial ID was reusable with different inputs")
	}
	altered.ID = "probe-replacement"
	req := MatrixPlan{ReplaceFailed: &FailedTrialReplacement{ID: "probe", Trial: altered}}
	if _, err := r.Plan(context.Background(), req); err == nil {
		t.Fatal("failed trial replacement exceeded the light budget")
	}
	p, _ := Preset("light")
	p.TrialMax = 2
	if _, err := r.SetProtocol(context.Background(), p, "allow one replacement"); err != nil {
		t.Fatal(err)
	}
	rows, err := r.Plan(context.Background(), req)
	if err != nil || len(rows) != 1 || rows[0].ID != "probe-replacement" {
		t.Fatalf("replacement: %+v, %v", rows, err)
	}
	var archived TrialRecord
	if err := r.readJSON("trial_history/probe.json", &archived); err != nil {
		t.Fatal(err)
	}
	if err := r.saveJSON("trials/probe.json", archived); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Plan(context.Background(), req); err != nil {
		t.Fatalf("repeat replacement after interruption: %v", err)
	}
	f.task = BacktestTask{ID: 2}
	assertProgress(t, r, f, "submitted")
	if _, err := r.Plan(context.Background(), MatrixPlan{Trials: []Trial{probeTrial()}}); err == nil {
		t.Fatal("archived trial ID was reusable")
	}
}

func TestResearchWithdrawPlanned(t *testing.T) {
	r := newTestRun(t, "light")
	beginProbe(t, r)
	p, _ := Preset("light")
	p.TrialMax, p.OptionalPhases = 3, []string{"screen"}
	if _, err := r.SetProtocol(context.Background(), p, "allow two screens"); err != nil {
		t.Fatal(err)
	}
	e := Experiment{TrainStart: "2024-01-01", TrainEnd: "2024-02-01"}
	probe := probeTrial()
	screen := func(tf string) Trial {
		cfg := editPolicies(normalizeProbeConfig(t, probe), func(_ int, policy map[string]any) {
			policy["run_timeframes"] = []any{tf}
		})
		return Trial{ID: "screen-" + tf, Phase: "screen", Config: cfg}
	}
	first, second := screen("5m"), screen("1h")
	if _, err := r.Plan(context.Background(), MatrixPlan{Experiment: &e, Trials: []Trial{probe, first, second}}); err != nil {
		t.Fatal(err)
	}
	p.TrialMax, p.OptionalPhases = 2, nil
	if _, err := r.SetProtocol(context.Background(), p, "disable screens and reduce budget"); err != nil {
		t.Fatal(err)
	}
	f := &fakeBacktests{task: BacktestTask{ID: 1}, summary: json.RawMessage(`{}`)}
	wantWithdrawalHint := func(want string) {
		t.Helper()
		_, err := r.Advance(t.Context(), f, false)
		if err == nil || !strings.Contains(err.Error(), want) || !strings.Contains(err.Error(), "research_plan") ||
			!strings.Contains(err.Error(), "withdraw") {
			t.Fatalf("expected %q with withdrawal hint, got %v", want, err)
		}
	}
	wantWithdrawalHint("trial budget")
	reason := "screen disabled"
	withdrawSecond := MatrixPlan{Withdraw: &PlannedTrialWithdrawal{ID: second.ID, Reason: reason}}
	if _, err := r.Plan(context.Background(), MatrixPlan{Withdraw: &PlannedTrialWithdrawal{ID: second.ID, Reason: "  "}}); err == nil {
		t.Fatal("withdrawal accepted an empty reason")
	}
	if _, err := r.Plan(context.Background(), MatrixPlan{Withdraw: withdrawSecond.Withdraw, Screen: true}); err == nil {
		t.Fatal("withdrawal accepted a mixed request")
	}
	if rows, err := r.Plan(context.Background(), withdrawSecond); err != nil || len(rows) != 2 || rows[1].ID != first.ID {
		t.Fatalf("withdrew %s: %+v, %v", second.ID, rows, err)
	}
	assertProgress(t, r, f, "submitted")
	f.task.Terminal, f.task.Status = true, taskDone
	assertProgress(t, r, f, "completed")
	wantWithdrawalHint(first.ID)
	if f.calls != 1 {
		t.Fatalf("invalid trial reached submission: %d calls", f.calls)
	}
	if _, err := r.Plan(context.Background(), MatrixPlan{Withdraw: &PlannedTrialWithdrawal{ID: probe.ID, Reason: reason}}); err == nil {
		t.Fatal("withdrawal accepted a completed trial")
	}
	withdrawFirst := MatrixPlan{Withdraw: &PlannedTrialWithdrawal{ID: first.ID, Reason: reason}}
	if rows, err := r.Plan(context.Background(), withdrawFirst); err != nil || len(rows) != 1 || rows[0].ID != probe.ID {
		t.Fatalf("withdrew %s: %+v, %v", first.ID, rows, err)
	}
	var history []matrixWithdrawal
	if err := r.readJSON(matrixWithdrawalFile, &history); err != nil || len(history) != 2 ||
		!reflect.DeepEqual(history[0].Trial, second) || !reflect.DeepEqual(history[1].Trial, first) ||
		history[1].Reason != reason || history[1].At.IsZero() || history[1].Pending {
		t.Fatalf("withdrawal history: %+v, %v", history, err)
	}
	p.OptionalPhases = []string{"screen"}
	if _, err := r.SetProtocol(context.Background(), p, "restore one screen"); err != nil {
		t.Fatal(err)
	}
	if rows, err := r.Plan(context.Background(), MatrixPlan{Trials: []Trial{first}}); err != nil || len(rows) != 2 {
		t.Fatalf("withdrew row should free budget and allow replanning: %+v, %v", rows, err)
	}
}

func normalizeProbeConfig(t *testing.T, probe Trial) map[string]any {
	t.Helper()
	rows, err := normalizedTrials([]Trial{probe})
	if err != nil {
		t.Fatal(err)
	}
	return rows[0].Config
}

func TestResearchWithdrawalRecovery(t *testing.T) {
	for _, committed := range []bool{false, true} {
		name := "before matrix write"
		if committed {
			name = "after matrix write"
		}
		t.Run(name, func(t *testing.T) {
			r := newTestRun(t, "light")
			row := probeTrial()
			rows, err := r.Plan(context.Background(), MatrixPlan{Trials: []Trial{row}})
			if err != nil {
				t.Fatal(err)
			}
			reason := "reduce trials"
			if err := r.saveJSON(matrixWithdrawalFile, []matrixWithdrawal{{time.Now().UTC(), reason, rows[0], true}}); err != nil {
				t.Fatal(err)
			}
			if committed {
				if err := r.saveJSON("matrix.json", rows[:0]); err != nil {
					t.Fatal(err)
				}
			}
			req := MatrixPlan{Withdraw: &PlannedTrialWithdrawal{ID: row.ID, Reason: reason}}
			if rows, err := r.Plan(context.Background(), req); err != nil || len(rows) != 0 {
				t.Fatalf("retry: %+v, %v", rows, err)
			}
			var history []matrixWithdrawal
			if err := r.readJSON(matrixWithdrawalFile, &history); err != nil || len(history) != 1 || history[0].Pending {
				t.Fatalf("recovered history: %+v, %v", history, err)
			}
		})
	}
}

func TestResearchExecutionSourceContext(t *testing.T) {
	trial := auditedTrial{
		columns: map[string]int{"sid": 0, "symbol": 1},
		orders:  [][]string{{"1", "BTC/USDT"}},
		events: []signalEvent{
			{Kind: "fill", Action: "entry", At: 60_000, Symbol: "BTC/USDT", Timeframe: "5m", Price: 10},
			{Kind: "fill", Action: "exit", At: 120_000, Symbol: "BTC/USDT", Timeframe: "5m", Price: 10},
		},
	}
	rec := TrialRecord{Trial: Trial{ID: "holdout"}, Task: BacktestTask{Start: 1, End: 180_000}}
	r := newTestRun(t, "light")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	source := func(got context.Context, key BarKey, _ int64) (*ExecutionBar, error) {
		calls++
		if got != ctx {
			t.Fatal("bar source did not receive the audit context")
		}
		return &ExecutionBar{BarKey: key, Low: 9, High: 11}, nil
	}
	evidence, err := r.execution(ctx, rec, trial, source)
	if err != nil || calls != 2 || len(evidence.Bars) != 2 {
		t.Fatalf("execution: %+v, calls=%d, %v", evidence, calls, err)
	}
	calls = 0
	_, err = r.execution(ctx, rec, trial, func(got context.Context, key BarKey, step int64) (*ExecutionBar, error) {
		bar, err := source(got, key, step)
		cancel()
		return bar, err
	})
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("canceled audit continued querying: calls=%d, %v", calls, err)
	}
}

func TestResearchFrozenRevalidationResume(t *testing.T) {
	r := newTestRun(t, "light")
	beginProbe(t, r)
	p, _ := Preset("light")
	p.OptionalPhases = []string{"screen", "holdout"}
	p.TrialMax = 3
	if _, err := r.SetProtocol(context.Background(), p, "test frozen windows"); err != nil {
		t.Fatal(err)
	}
	e := Experiment{
		TrainStart: "2024-01-01", TrainEnd: "2024-02-01",
		HoldoutStart: "2024-02-01", HoldoutEnd: "2024-03-01",
		SelectedTimeframe: "5m", SelectionReason: "only synthetic screen", FrozenTrial: "screen",
	}
	probe := probeTrial()
	train := Trial{"screen", "screen", maps.Clone(probe.Config)}
	if _, err := r.Plan(context.Background(), MatrixPlan{Experiment: &e, Trials: []Trial{probe, train}, Holdout: true}); err == nil {
		t.Fatal("holdout cannot be generated before the frozen row is planned")
	}
	if _, err := r.Plan(context.Background(), MatrixPlan{Experiment: &e, Trials: []Trial{probe, train}}); err != nil {
		t.Fatal(err)
	}
	if _, err := r.Plan(context.Background(), MatrixPlan{Holdout: true}); err != nil {
		t.Fatal(err)
	}
	f := &fakeBacktests{summary: json.RawMessage("{}")}
	for id := int64(1); id <= 3; id++ {
		f.task = BacktestTask{ID: id, Status: taskDone, Terminal: true}
		assertProgress(t, r, f, "submitted")
		assertProgress(t, r, f, "completed")
	}
	p.OptionalPhases = nil
	state, err := r.SetProtocol(context.Background(), p, "preserve frozen evidence and stop planning additional screen and holdout trials")
	if err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := r.completedMatrix(state); err != nil {
		t.Fatalf("completed evidence rejected after revision: %v", err)
	}
	plan := RevalidationPlan{Primary: "holdout", Windows: []RevalidationWindow{
		{ID: "later", Pairs: []string{"BTC/USDT"}, Start: "2024-02-15", End: "2024-04-01"},
	}}
	if err := r.SetRevalidation(context.Background(), plan); err == nil {
		t.Fatal("same-symbol overlapping frozen window accepted")
	}
	plan.Windows[0].Start = "2024-03-01"
	if err := r.SetRevalidation(context.Background(), plan); err != nil {
		t.Fatal(err)
	}
	f.task.ID = 4
	f.submitErr = context.DeadlineExceeded
	progress, err := r.Advance(t.Context(), f, true)
	if err != nil || progress.Status != "timeout" {
		t.Fatalf("interrupted revalidation: %+v, %v", progress, err)
	}
	f.submitErr = nil
	for _, want := range []string{"submitted", "completed", "done"} {
		progress, err = r.Advance(t.Context(), f, true)
		if err != nil || progress.Status != want {
			t.Fatalf("want %s, got %+v, %v", want, progress, err)
		}
	}
	if f.keys[3] != f.keys[4] {
		t.Fatal("revalidation changed the submission key on resume")
	}
	plan.Windows[0].End = "2024-05-01"
	if err := r.SetRevalidation(context.Background(), plan); err == nil {
		t.Fatal("changed submitted frozen plan accepted")
	}
	saveFixture(t, r, "workspace/"+BinaryName(), "changed binary")
	if _, err := r.Advance(t.Context(), f, true); err == nil {
		t.Fatal("changed frozen binary accepted")
	}
}

func TestResearchChangedSlippageExitKeepsEntryComparison(t *testing.T) {
	columns := map[string]int{"symbol": 0, "timeframe": 1, "direction": 2, "entAt": 3, "entTag": 4, "exitAt": 5, "exitTag": 6, "entPrice": 7, "exitPrice": 8}
	base := auditedTrial{columns: columns, orders: [][]string{{"BTC/USDT", "5m", "long", "t1", "entry", "t2", "stop", "100", "90"}}}
	stress := auditedTrial{columns: columns, orders: [][]string{{"BTC/USDT", "5m", "long", "t1", "entry", "t3", "target", "101", "120"}}}
	got := compareSlippage("base", "stress", base, stress)
	if got.MatchedPaths || got.Entries.MoreAdverse != 1 || got.Entries.ChangedExits != 1 {
		t.Fatalf("wrong entry comparison: %+v", got)
	}
}

func TestResearchReportGolden(t *testing.T) {
	p, _ := Preset("default")
	upi, stressed, later, gross, net := 1.125, -.25, .75, .125, .25
	steady, stressSteady, laterSteady := .625, -.0625, .5
	const start, end, next = 1735689600000, 1751328000000, 1767225600000
	main := TrialMetrics{ID: "holdout", Phase: "holdout", Start: start, End: end, UPI: &upi, Steady: &steady, Sharpe: 1.5, Return: 4.5, Drawdown: 2.25, Orders: 120}
	stress := TrialMetrics{ID: "stress", Phase: "stress", UPI: &stressed, Steady: &stressSteady, Sharpe: -.5, Return: -1, Drawdown: 2.25, Orders: 110}
	result := CheckResult{
		experiment: Experiment{TrainStart: "2024-01-01", TrainEnd: "2025-01-01", FrozenTrial: "tune"},
		protocol:   p,
		Metrics: Assessment{Primary: main.ID, Trials: []TrialMetrics{{ID: "tune"}, main, stress, {ID: "prefix"}},
			Revalidation: []TrialMetrics{{ID: "later", Start: end, End: next, UPI: &later, Steady: &laterSteady, Sharpe: .75, Orders: 106, Pairs: []string{"BTC/USDT"}}}},
		Audit: Audit{
			Trials: map[string]TrialAudit{
				main.ID:   {GrossWinnerShare: &gross, WinnerShare: &net, NetWithoutWinner: 75},
				stress.ID: {Flags: []string{"illustrative_flag"}},
			},
			Prefixes:  []PrefixAudit{{Short: "prefix", Status: "match", Signals: 12, Fills: 10, Orders: [2]int{4, 4}, Marks: 31}},
			Slippage:  []SlippageAudit{{Base: main.ID, Stress: stress.ID, BPS: [2]float64{2, 10}}},
			Execution: &ExecutionEvidence{Fills: 11, Terminal: 1, PhysicalTimeframes: map[string]int{"1m": 7, "5m": 2}, MissingBar: 1, Coarse: 2},
		},
	}
	want, err := os.ReadFile("testdata/python-report-golden.md")
	if err != nil {
		t.Fatal(err)
	}
	var actual strings.Builder
	renderHoldoutEvidence(&actual, result, main)

	if actual.String() != string(want) {
		t.Fatalf("render differs from the golden fixture:\n%s\nwant:\n%s", actual.String(), want)
	}
}

func TestResearchOfflineCheckAndPruneRecovery(t *testing.T) {
	r := newTestRun(t, "light")
	beginProbe(t, r)
	trial := probeTrial()
	if _, err := r.Plan(context.Background(), MatrixPlan{Trials: []Trial{trial}}); err != nil {
		t.Fatal(err)
	}
	w, _ := trial.window()
	zero := float64(0)
	detail, _ := json.Marshal(EngineMetrics{
		UI: &zero, Start: w.start, End: w.end, Marks: [][2]float64{{float64(w.start), 100}, {float64(w.end), 100}},
	})
	f := &fakeBacktests{task: BacktestTask{ID: 1, Periods: "5m", Path: "0123456789", Start: w.start, End: w.end}}
	f.summary, _ = json.Marshal(map[string]any{
		"source": map[string]any{"task_id": 1, "version": r.Manifest.Version},
		"data":   map[string]any{"detail": json.RawMessage(detail)},
	})
	assertProgress(t, r, f, "submitted")
	f.task.Status, f.task.Terminal = taskDone, true
	assertProgress(t, r, f, "completed")
	assertProgress(t, r, f, "done")
	dir := "workspace/data/backtest/0123456789/"
	saveFixture(t, r, dir+"detail.json", string(detail))
	saveFixture(t, r, dir+"config.yml", "display_timezone: UTC\nbt_slippage_bps: 2\npairs: [BTC/USDT]\nrun_policy: [{name: Example, run_timeframes: [5m]}]\n")
	saveFixture(t, r, dir+"orders.csv", "symbol,entAt,exitAt,exitTag,entPrice,exitPrice,entAmount,exitAmount,entFee,exitFee,funding,profit\n")
	saveFixture(t, r, dir+"signals.jsonl", "{\"version\":1}\n")
	saveFixture(t, r, "backtest.md", "probe")
	stage(t, r, "backtest", "done", "")
	stage(t, r, "report", "start", "")
	saveFixture(t, r, "report.md", "report\n[Evidence](report-evidence.md)")
	if _, err := r.AuditRun(context.Background(), "probe", "faithful", nil); err != nil {
		t.Fatal(err)
	}
	if _, err := r.RegisterMetrics(context.Background()); err != nil {
		t.Fatal(err)
	}
	stage(t, r, "report", "done", "")
	result, err := r.Check(context.Background())
	if err != nil || result.Rating.Grade != "C" || !slices.Contains(result.Metrics.Deviations, "no_holdout") {
		t.Fatalf("check: %+v, %v", result, err)
	}
	saveFixture(t, r, dir+"signals.jsonl", "{\"version\":1}\n\n")
	if _, err := r.Check(context.Background()); err == nil {
		t.Fatal("tampered signal evidence accepted")
	}
	saveFixture(t, r, dir+"signals.jsonl", "{\"version\":1}\n")
	plan, err := r.Prune(context.Background(), false)
	if err != nil || len(plan.Pending) != 1 {
		t.Fatalf("preview: %+v %v", plan, err)
	}
	if _, err := r.root.Stat("pruned.json"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("preview wrote prune receipt: %v", err)
	}
	if err := r.saveJSON("pruned.json", plan); err != nil {
		t.Fatal(err)
	}
	if err := r.root.Remove(plan.Pending[0].Path); err != nil {
		t.Fatal(err)
	}
	plan, err = r.Prune(context.Background(), true)
	if err != nil || len(plan.Deleted) != 1 || len(plan.Pending) != 0 {
		t.Fatalf("resume: %+v %v", plan, err)
	}
	if result, err = r.Check(context.Background()); err != nil || !slices.Contains(result.Skipped, "workspace executable digest against file") {
		t.Fatalf("check without executable: %+v %v", result, err)
	}
}

func TestResearchRunRejectsEscapingEvidence(t *testing.T) {
	r := newTestRun(t, "light")
	target := filepath.Join(t.TempDir(), "outside")
	if err := os.WriteFile(target, []byte("secret"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, filepath.Join(r.dir, "outside")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if _, err := r.digest("outside"); err == nil {
		t.Fatal("read escaped run directory")
	}
}

func TestResearchPruneVerifiesArchiveBeforeRetiringRaw(t *testing.T) {
	r := newTestRun(t, "light")
	const name = "workspace/data/backtest/0123456789/signals.jsonl"
	raw := strings.Repeat("original raw evidence\n", 15000)
	saveFixture(t, r, name, raw)
	file := PruneFile{Path: name, SHA256: digestBytes([]byte(raw)), Bytes: int64(len(raw)), Action: "gzip"}
	saveFixture(t, r, name+".gz", "incomplete archive")
	if err := r.applyPruneFile(file); err == nil {
		t.Fatal("deleted raw evidence despite an invalid archive")
	}
	if got, err := r.digest(name); err != nil || got != file.SHA256 {
		t.Fatalf("raw evidence missing or changed: %s, %v", got, err)
	}
	if err := r.root.Remove(name + ".gz"); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := r.applyPruneFile(file); err != nil {
			t.Fatal(err)
		}
	}
	got, err := r.evidenceFile(name)
	if err != nil || digestBytes(got) != file.SHA256 {
		t.Fatalf("compressed evidence differs: %v", err)
	}
}

func TestResearchAssessmentGolden(t *testing.T) {
	var fixture struct {
		Plan   Experiment                      `json:"experiment"`
		Trials []Trial                         `json:"trials"`
		Cases  map[string]struct{ Valid bool } `json:"protocol_cases"`
		Equity []struct {
			Marks      [][2]float64
			Liquidated bool
			UI, UPI    *float64
			Text       string `json:"upi_text"`
		}
		RatingPlan struct {
			Experiment
			Grid map[string][]float64 `json:"neighborhood_grids"`
		} `json:"rating_plan"`
		Revalidation []TrialMetrics
		Ratings      []struct {
			Name    string
			Metrics struct {
				Assessment
				Lookahead struct{ Prefixes []PrefixAudit }
			}
			Grade string
			Flags []string
			Risks []string `json:"risk_flags"`
		}
	}
	raw, err := os.ReadFile("testdata/python-golden.json")
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(raw, &fixture); err != nil {
		t.Fatal(err)
	}
	p, _ := Preset("default")
	rows := fixture.Trials
	outside := slices.Clone(rows)
	outside[6].Config = cloneConfig(outside[6].Config)
	outside[6].Config["time_end"] = "2024-08-01"
	for name, sequence := range map[string][]Trial{
		"valid": rows, "missing_screen": {rows[0], rows[1], rows[3]},
		"late_tune": append(slices.Clone(rows[:5]), rows[3]), "shortened_outside_window": outside,
	} {
		t.Run(name, func(t *testing.T) {
			var err error
			for i, row := range sequence {
				if err = validateTrial(p, fixture.Plan, row, sequence[:i]); err != nil {
					break
				}
			}
			if (err == nil) != fixture.Cases[name].Valid {
				t.Fatalf("protocol verdict differs from the golden fixture: %v", err)
			}
		})
	}
	for _, e := range fixture.Equity {
		ui, upi, err := equityMetrics(e.Marks, e.Liquidated, 0)
		if err != nil || !optionalNear(ui, e.UI) || !optionalNear(upi, e.UPI) || printMetric(upi) != e.Text {
			t.Fatalf("equity differs from the golden fixture: %v %v %v", ui, upi, err)
		}
	}
	p.Objective = "upi" // the rating fixture was produced with the UPI objective
	for _, item := range fixture.Ratings {
		t.Run(item.Name, func(t *testing.T) {
			m := item.Metrics.Assessment
			m.Revalidation = fixture.Revalidation
			e := fixture.RatingPlan.Experiment
			e.ParameterGrid = fixture.RatingPlan.Grid
			records := make(map[string]TrialRecord)
			var main auditedTrial
			for _, t := range m.Trials {
				if t.ID == m.Primary {
					main.detail = EngineMetrics{UPI: t.UPI, Orders: t.Orders, Return: t.Return, Start: t.Start, End: t.End}
				}
				// Populate the neighborhood parameters below.
				records[t.ID] = TrialRecord{Trial: Trial{ID: t.ID, Phase: t.Phase}}
			}
			for _, length := range []float64{10, 15, 20, 25, 30} {
				id := map[float64]string{10: "n10", 15: "n15", 20: "tune", 25: "n25", 30: "n30"}[length]
				rec := records[id]
				rec.Config = map[string]any{"run_policy": []any{map[string]any{"name": "example", "params": map[string]any{"length": length}}}}
				records[id] = rec
			}
			share := .1
			a := Audit{Trials: map[string]TrialAudit{m.Primary: {WinnerShare: &share}},
				Prefixes: item.Metrics.Lookahead.Prefixes, Slippage: []SlippageAudit{{BPS: [2]float64{2, 10}}}}
			got := grade(p, e, m, a, main, records)
			if got.Grade != item.Grade || !reflect.DeepEqual(got.Flags, item.Flags) || !reflect.DeepEqual(got.Risks, item.Risks) {
				t.Fatalf("rating differs from the golden fixture: %+v, expected grade %s flags %v risks %v", got, item.Grade, item.Flags, item.Risks)
			}
		})
	}
}
