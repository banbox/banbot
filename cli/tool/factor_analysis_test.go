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
