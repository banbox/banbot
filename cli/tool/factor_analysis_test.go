package tool

import (
	"bytes"
	"encoding/json"
	"math"
	"os"
	"strings"
	"testing"
	"testing/fstest"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/runner"
)

func num(v float64) fcore.Numeric { return fcore.Numeric{Value: v, Validity: fcore.Valid} }

// factorEvents writes the evaluation events of three consecutive decisions of strategy id the way a factor run
// does (research.Evaluate -> runner.JSONOutput), so the golden pins the whole path from the real computation.
func factorEvents(t *testing.T, id string, flip bool) []byte {
	t.Helper()
	spec := research.LabelSpec{Name: "r10", Kind: research.CloseToClose, Horizon: 10, PeriodsPerYear: 8760}
	var sids []int32
	for sid := int32(1); sid <= 10; sid++ {
		sids = append(sids, sid)
	}
	universe := fcore.Universe{Version: "u1", Evaluation: sids}
	var buf bytes.Buffer
	out := &runner.JSONOutput{Writer: &buf, NoPanel: true, StrategyID: id}
	var previous map[string]map[int32]fcore.Numeric
	for step, decision := range []int64{100, 200, 300} {
		values := map[int32]fcore.Numeric{}
		for _, sid := range sids {
			x := float64(sid)
			if flip && step == 2 {
				x = float64(11 - sid) // the ranking inverts: top quantile fully replaced, IC turns negative
			}
			values[sid] = num(x)
		}
		frame := fcore.Frame{DecisionTime: decision, SnapshotID: "snap", Values: map[string]map[int32]fcore.Numeric{"momentum": values}}
		var labels []research.Label
		for _, sid := range sids {
			label, err := research.ReturnLabel(spec, sid, decision, decision, decision+10, decision+10, num(100), num(100+float64(sid)))
			if err != nil {
				t.Fatal(err)
			}
			labels = append(labels, label)
		}
		report, err := research.Evaluate(frame, universe, labels, research.EvaluationSpec{AsOf: decision + 10, PrimaryLabel: "r10", PreviousColumns: previous})
		if err != nil {
			t.Fatal(err)
		}
		if err := out.Evaluation(report); err != nil {
			t.Fatal(err)
		}
		previous = frame.Values
	}
	return buf.Bytes()
}

func TestFactorAnalysisGolden(t *testing.T) {
	events := append(factorEvents(t, "s2", true), factorEvents(t, "s1", false)...)
	events = append(events, []byte(`{"Kind":"decision","DecisionTime":100}`+"\n")...)
	source := fstest.MapFS{"run/events.jsonl": {Data: events}}
	result, err := analyzeFactorRun(source)
	if err != nil {
		t.Fatal(err)
	}
	if result.SchemaVersion != research.AnalysisSchemaVersion || len(result.Strategies) != 2 || result.Strategies[0].StrategyID != "s1" {
		t.Fatalf("result = %+v", result)
	}
	got := mustIndentJSON(t, result)
	const path = "testdata/factor_analysis.golden.json"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || string(want) != string(got) {
		t.Fatalf("factor analysis payload changed (err=%v), got:\n%s", err, got)
	}
	// stable factor: IC 1 at every decision, top quantile unchanged
	s1 := result.Strategies[0].Columns[0]
	if s1.TopQuantileTurnover.Mean == nil || *s1.TopQuantileTurnover.Mean != 0 || len(s1.TopQuantileTurnover.Series) != 2 {
		t.Fatalf("turnover = %+v", s1.TopQuantileTurnover)
	}
	if label := s1.Labels[0]; label.MeanIC == nil || *label.MeanIC < 0.999 || label.Sections != 3 {
		t.Fatalf("label = %+v", label)
	}
}

// multiHorizonEvents writes what a run with labels r10 and r150 produces: per decision one evaluation event per
// horizon, written only once that horizon matured (so decisions 300 and 400 never got an r150 event), with target
// weights (long sid 10, short sid 1), a second correlated column and a second strategy-wide label kind.
func multiHorizonEvents(t *testing.T) []byte {
	t.Helper()
	var sids []int32
	for sid := int32(1); sid <= 10; sid++ {
		sids = append(sids, sid)
	}
	universe := fcore.Universe{Version: "u1", Evaluation: sids}
	var buf bytes.Buffer
	out := &runner.JSONOutput{Writer: &buf, NoPanel: true, StrategyID: "multi"}
	horizons := []research.LabelSpec{
		{Name: "r10", Kind: research.ExecutableReturn, Horizon: 10, PeriodsPerYear: 8760},
		{Name: "r150", Kind: research.ExecutableReturn, Horizon: 150, PeriodsPerYear: 8760},
	}
	var previous map[string]map[int32]fcore.Numeric
	previousWeights := map[int32]float64{}
	for step, decision := range []int64{100, 200, 300, 400} {
		momentum, value := map[int32]fcore.Numeric{}, map[int32]fcore.Numeric{}
		for _, sid := range sids {
			momentum[sid] = num(float64(sid))
			value[sid] = num(float64((int(sid)*7 + step) % 11))
		}
		frame := fcore.Frame{DecisionTime: decision, SnapshotID: "snap", Values: map[string]map[int32]fcore.Numeric{"momentum": momentum, "value": value}}
		weights := map[int32]float64{10: 0.5, 1: -0.5}
		if step == 3 {
			weights = map[int32]float64{9: 0.5, 2: -0.5}
		}
		for _, spec := range horizons {
			asOf := decision + spec.Horizon + 5
			if asOf > 420 {
				continue // not matured when the run ended
			}
			var labels []research.Label
			for _, sid := range sids {
				gain := float64(sid)
				if spec.Horizon > 100 {
					gain = 20 - gain // the long horizon reverses: the IC decays through zero to negative
				}
				label, err := research.ReturnLabel(spec, sid, decision, decision+1, decision+1+spec.Horizon, decision+1+spec.Horizon, num(100), num(100+gain))
				if err != nil {
					t.Fatal(err)
				}
				labels = append(labels, label)
			}
			report, err := research.Evaluate(frame, universe, labels, research.EvaluationSpec{AsOf: asOf, PrimaryLabel: spec.Name, CostRate: 0.001,
				CurrentWeights: weights, PreviousWeights: previousWeights, PreviousColumns: previous})
			if err != nil {
				t.Fatal(err)
			}
			if err := out.Evaluation(report); err != nil {
				t.Fatal(err)
			}
		}
		previous, previousWeights = frame.Values, weights
	}
	return buf.Bytes()
}

// TestFactorAnalysisMultiHorizon: two horizons that mature at different times must not reject the artifact. Each
// horizon only counts the decisions it matured for, the unmatured ones are counted, the horizons come out in
// decay-curve order, and the portfolio, long-short and correlation outputs are present.
func TestFactorAnalysisMultiHorizon(t *testing.T) {
	result, err := analyzeFactorRun(fstest.MapFS{"run/events.jsonl": {Data: multiHorizonEvents(t)}})
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Strategies) != 1 {
		t.Fatalf("strategies = %d", len(result.Strategies))
	}
	st := result.Strategies[0]
	if st.Decisions != 4 || st.Evaluations != 6 {
		t.Fatalf("decisions=%d evaluations=%d", st.Decisions, st.Evaluations)
	}
	labels := st.Columns[0].Labels
	if len(labels) != 2 || labels[0].Label != "r10" || labels[1].Label != "r150" || labels[0].HorizonMS != 10 || labels[1].HorizonMS != 150 {
		t.Fatalf("labels = %+v", labels)
	}
	short, long := labels[0], labels[1]
	if short.MaturedSections != 4 || short.UnmaturedSections != 0 || long.MaturedSections != 2 || long.UnmaturedSections != 2 || long.Sections != 2 {
		t.Fatalf("short=%+v long=%+v", short, long)
	}
	if short.MeanIC == nil || *short.MeanIC < 0.999 || long.MeanIC == nil || *long.MeanIC > -0.999 {
		t.Fatalf("decay: short IC %v long IC %v", short.MeanIC, long.MeanIC)
	}
	if short.MeanLongShort == nil || *short.MeanLongShort <= 0 || long.MeanLongShort == nil || *long.MeanLongShort >= 0 {
		t.Fatalf("long-short: %v %v", short.MeanLongShort, long.MeanLongShort)
	}
	if len(st.Portfolio) != 2 || st.Portfolio[0].Label != "r10" || len(st.Portfolio[1].Series) != 2 {
		t.Fatalf("portfolio = %+v", st.Portfolio)
	}
	if len(st.Correlations.Columns) != 2 || st.Correlations.Matrix[0][1] == nil || *st.Correlations.Matrix[0][0] != 1 {
		t.Fatalf("correlations = %+v", st.Correlations)
	}
	checkGolden(t, "testdata/factor_analysis_multi_horizon.golden.json", mustIndentJSON(t, result))
}

func checkGolden(t *testing.T, path string, got []byte) {
	t.Helper()
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || string(want) != string(got) {
		t.Fatalf("factor analysis payload changed (err=%v), got:\n%s", err, got)
	}
}

func TestFactorAnalysisWithoutEvaluations(t *testing.T) {
	result, err := analyzeFactorRun(fstest.MapFS{"events.jsonl": {Data: []byte(`{"Kind":"decision"}` + "\n")}})
	if err != nil || result.Strategies == nil || len(result.Strategies) != 0 {
		t.Fatalf("result = %+v err = %v", result, err)
	}
	if _, err := analyzeFactorRun(fstest.MapFS{}); err == nil {
		t.Fatal("missing events.jsonl must fail")
	}
	if _, err := analyzeFactorRun(fstest.MapFS{"events.jsonl": {Data: []byte(`{"Kind":"evaluation","Report":` + strings.Repeat("x", 3) + "}\n")}}); err == nil {
		t.Fatal("corrupt evaluation must fail")
	}
}

// mustIndentJSON renders v with every float rounded to 9 decimals: the golden pins the shape and the values,
// not the last bits of libm/FMA differences between architectures.
func mustIndentJSON(t *testing.T, v any) []byte {
	t.Helper()
	raw, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	var tree any
	if err := json.Unmarshal(raw, &tree); err != nil {
		t.Fatal(err)
	}
	var round func(any) any
	round = func(x any) any {
		switch n := x.(type) {
		case float64:
			return math.Round(n*1e9) / 1e9
		case []any:
			for i := range n {
				n[i] = round(n[i])
			}
		case map[string]any:
			for k := range n {
				n[k] = round(n[k])
			}
		}
		return x
	}
	out, err := json.MarshalIndent(round(tree), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return append(out, '\n')
}

// A run that ended without evaluations because its decision grid missed the stored bars says so in `issues`
// instead of looking like an empty factor.
func TestFactorAnalysisReportsRunIssues(t *testing.T) {
	events := `{"Kind":"run-completed","version":1,"status":"incomplete","result":{"Issues":[{"severity":"error","code":"factor_grid_misaligned","path":"run_timeframes","strategy_id":"s1","message":"grid ends at 07:00 but bars end at 16:00"}]}}` + "\n"
	got, err := analyzeEvaluationEvents(strings.NewReader(events))
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Strategies) != 0 || len(got.Issues) != 1 || got.Issues[0].Code != "factor_grid_misaligned" || got.Issues[0].Severity != "error" {
		t.Fatalf("issues not reported: %+v", got)
	}
	clean, err := analyzeEvaluationEvents(strings.NewReader(""))
	if err != nil {
		t.Fatal(err)
	}
	if clean.Issues == nil || len(clean.Issues) != 0 {
		t.Fatalf("a clean run reports an empty list, got %#v", clean.Issues)
	}
}
