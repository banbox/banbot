package tool

import (
	"bytes"
	"encoding/json"
	"errors"
	"math"
	"os"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/banbox/banbot/cli/cmdkit"
	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
)

// snapshotRun writes the events of one strategy over decisions 100, 200, 300 the way a factor run does: panel rows
// (research.WritePanel), the decision event, then the evaluation of the real research.Evaluate. Instrument sid has
// the label return sid/100. Values: sid 3 and 4 tie, sid 10 is missing (not in the frame) at decision 200.
// Target weights: +0.5 on sid 9 and -0.5 on sid 1 at 100 and 200, sid 8 and 2 at 300.
func snapshotRun(t *testing.T, id string, noPanel bool) []byte {
	return snapshotRunAt(t, id, noPanel, 0)
}

func snapshotRunAt(t *testing.T, id string, noPanel bool, base int64) []byte {
	t.Helper()
	spec := research.LabelSpec{Name: "r10", Kind: research.CloseToClose, Horizon: 10, PeriodsPerYear: 8760}
	var sids []int32
	for sid := int32(1); sid <= 10; sid++ {
		sids = append(sids, sid)
	}
	universe := fcore.Universe{Version: "u1", Evaluation: sids}
	var buf bytes.Buffer
	for _, step := range []int64{100, 200, 300} {
		decision := base + step
		values, other := map[int32]fcore.Numeric{}, map[int32]fcore.Numeric{}
		for _, sid := range sids {
			x := float64(sid)
			if sid == 4 {
				x = 3 // ties with sid 3
			}
			if sid == 10 && step == 200 {
				continue
			}
			values[sid] = num(x)
			other[sid] = num(-x)
		}
		snapshot := "snap-" + id
		frame := fcore.Frame{DecisionTime: decision, SnapshotID: snapshot, Values: map[string]map[int32]fcore.Numeric{"momentum": values, "value": other}}
		if !noPanel {
			if err := research.WritePanel(&buf, frame, []string{"momentum", "value"}, sids); err != nil {
				t.Fatal(err)
			}
		}
		targets := map[int32]float64{9: 0.5, 1: -0.5}
		if step == 300 {
			targets = map[int32]float64{8: 0.5, 2: -0.5}
		}
		if step == 300 {
			targets = map[int32]float64{8: 0.5, 2: -0.5}
		}
		raw, _ := json.Marshal(struct {
			Kind         string
			DecisionTime int64
			Spec         map[string]string
			Targets      map[int32]float64
		}{"decision", decision, map[string]string{"StrategyID": id, "SnapshotID": snapshot}, targets})
		buf.Write(append(raw, '\n'))
		var labels []research.Label
		for _, sid := range sids {
			label, err := research.ReturnLabel(spec, sid, decision, decision, decision+10, decision+10, num(100), num(100+float64(sid)))
			if err != nil {
				t.Fatal(err)
			}
			labels = append(labels, label)
		}
		report, err := research.Evaluate(frame, universe, labels, research.EvaluationSpec{AsOf: decision + 10, PrimaryLabel: "r10", Layers: research.NewLayerBook()})
		if err != nil {
			t.Fatal(err)
		}
		raw, _ = json.Marshal(struct {
			Kind, StrategyID string
			Report           research.Report
		}{"evaluation", id, report})
		buf.Write(append(raw, '\n'))
	}
	return buf.Bytes()
}

func runSnapshot(t *testing.T, events []byte, opts snapshotOptions) (*FactorSnapshot, error) {
	t.Helper()
	return snapshotFactorRun(fstest.MapFS{"events.jsonl": {Data: events}}, opts)
}

func mustSnapshot(t *testing.T, events []byte, opts snapshotOptions) *FactorSnapshot {
	t.Helper()
	out, err := runSnapshot(t, events, opts)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

func queryCode(err error) string {
	var q *cmdkit.QueryError
	if errors.As(err, &q) {
		return q.Code
	}
	return ""
}

func byID(s StrategySnapshot) map[int32]SnapshotInstrument {
	m := map[int32]SnapshotInstrument{}
	for _, in := range s.Instruments {
		m[in.SID] = in
	}
	return m
}

func TestFactorSnapshotGolden(t *testing.T) {
	out := mustSnapshot(t, snapshotRun(t, "s1", false), snapshotOptions{AtMS: 200, Column: "momentum"})
	got := mustIndentJSON(t, out)
	checkGolden(t, "testdata/factor_snapshot.golden.json", got)
}

// Decision 200: valid sids 1..9 (10 missing); values 1,2,3,3,5,6,7,8,9, ascending order 1,2,3,4,5,...9 (tie 3/4 by
// sid), n = 9, quantile = i*5/9 + 1 for i = 0..8: 1,1,2,2,3,3,4,4,5 .
func TestFactorSnapshotQuantilesTiesAndMissing(t *testing.T) {
	s := mustSnapshot(t, snapshotRun(t, "s1", false), snapshotOptions{AtMS: 200, Column: "momentum"}).Strategies[0]
	m := byID(s)
	wantQ := map[int32]int{1: 1, 2: 1, 3: 2, 4: 2, 5: 3, 6: 3, 7: 4, 8: 4, 9: 5}
	for sid, q := range wantQ {
		if m[sid].Quantile == nil || *m[sid].Quantile != q || *m[sid].Rank != int(sid) {
			t.Fatalf("sid %d = %+v, want quantile %d rank %d", sid, m[sid], q, sid)
		}
	}
	// tie: sid 3 ranks below sid 4 although equal values
	if *m[3].FactorValue != *m[4].FactorValue || *m[3].Rank >= *m[4].Rank {
		t.Fatalf("tie order: %+v %+v", m[3], m[4])
	}
	ten := m[10]
	if ten.FactorValue != nil || ten.Rank != nil || ten.Quantile != nil || ten.Validity == nil || *ten.Validity != "missing" {
		t.Fatalf("missing instrument = %+v", ten)
	}
	if s.Instruments[len(s.Instruments)-1].SID != 10 || s.Instruments[0].SID != 9 {
		t.Fatalf("order = %+v", s.Instruments)
	}
	if s.Quantiles != research.AnalysisQuantiles || s.QuantilesSource != "evaluation" {
		t.Fatalf("quantiles %d %s", s.Quantiles, s.QuantilesSource)
	}
}

// The derived quantiles must be the evaluation's own: the mean label return (sid/100) of each derived bucket equals
// the reported quantile return.
func TestFactorSnapshotMatchesEvaluationBuckets(t *testing.T) {
	for _, at := range []int64{100, 200, 300} {
		s := mustSnapshot(t, snapshotRun(t, "s1", false), snapshotOptions{AtMS: at, Column: "momentum"}).Strategies[0]
		sums, counts := make([]float64, s.Quantiles), make([]int, s.Quantiles)
		for _, in := range s.Instruments {
			if in.Quantile != nil {
				sums[*in.Quantile-1] += float64(in.SID) / 100
				counts[*in.Quantile-1]++
			}
		}
		for q, sq := range s.QuantileSummary {
			if sq.Members != counts[q] || sq.MeanReturn == nil || math.Abs(*sq.MeanReturn-sums[q]/float64(counts[q])) > 1e-12 {
				t.Fatalf("at %d quantile %d: %+v vs mean %v of %d", at, q+1, sq, sums[q]/float64(counts[q]), counts[q])
			}
		}
	}
}

func TestFactorSnapshotWeightsAndChange(t *testing.T) {
	s := mustSnapshot(t, snapshotRun(t, "s1", false), snapshotOptions{AtMS: 300, Column: "momentum"}).Strategies[0]
	m := byID(s)
	if s.PreviousDecisionTime == nil || *s.PreviousDecisionTime != 200 || !s.WeightsAvailable {
		t.Fatalf("snapshot %+v", s)
	}
	for sid, want := range map[int32][3]float64{9: {0, 0.5, -0.5}, 1: {0, -0.5, 0.5}, 8: {0.5, 0, 0.5}, 2: {-0.5, 0, -0.5}, 5: {0, 0, 0}} {
		in := m[sid]
		if in.Weight == nil || in.PreviousWeight == nil || in.WeightChange == nil || *in.Weight != want[0] || *in.PreviousWeight != want[1] || *in.WeightChange != want[2] {
			t.Fatalf("sid %d = %v %v %v want %v", sid, *in.Weight, *in.PreviousWeight, *in.WeightChange, want)
		}
	}
	// top quantile (sid 9..10 at 300): weights of members add up per quantile
	first := mustSnapshot(t, snapshotRun(t, "s1", false), snapshotOptions{AtMS: 100, Column: "momentum"}).Strategies[0]
	if first.PreviousDecisionTime != nil || byID(first)[9].PreviousWeight != nil || byID(first)[9].WeightChange != nil || *byID(first)[9].Weight != 0.5 {
		t.Fatalf("first decision has no predecessor: %+v", byID(first)[9])
	}
}

func TestFactorSnapshotInexactTime(t *testing.T) {
	events := snapshotRun(t, "s1", false)
	out := mustSnapshot(t, events, snapshotOptions{AtMS: 250, Column: "momentum"})
	s := out.Strategies[0]
	if out.RequestedTime != 250 || s.DecisionTime != 200 || s.Exact {
		t.Fatalf("got requested %d decision %d exact %v", out.RequestedTime, s.DecisionTime, s.Exact)
	}
	if exact := mustSnapshot(t, events, snapshotOptions{AtMS: 300, Column: "momentum"}).Strategies[0]; !exact.Exact || exact.DecisionTime != 300 {
		t.Fatalf("exact = %+v", exact)
	}
	if _, err := runSnapshot(t, events, snapshotOptions{AtMS: 99, Column: "momentum"}); queryCode(err) != "no_decision" {
		t.Fatalf("err = %v", err)
	}
}

func TestFactorSnapshotSeveralStrategies(t *testing.T) {
	events := append(snapshotRun(t, "s2", false), snapshotRun(t, "s1", false)...)
	out := mustSnapshot(t, events, snapshotOptions{AtMS: 250, Column: "momentum"})
	if len(out.Strategies) != 2 || out.Strategies[0].StrategyID != "s1" || out.Strategies[1].StrategyID != "s2" {
		t.Fatalf("strategies = %+v", out.Strategies)
	}
	for _, s := range out.Strategies {
		if s.DecisionTime != 200 || s.SnapshotID != "snap-"+s.StrategyID || len(s.Instruments) != 10 || s.Evaluation == nil {
			t.Fatalf("strategy %s = %+v", s.StrategyID, s)
		}
	}
	one := mustSnapshot(t, events, snapshotOptions{AtMS: 250, Column: "momentum", Strategy: "s2"})
	if len(one.Strategies) != 1 || one.Strategies[0].StrategyID != "s2" {
		t.Fatalf("strategy filter = %+v", one.Strategies)
	}
	if _, err := runSnapshot(t, events, snapshotOptions{AtMS: 250, Column: "momentum", Strategy: "nope"}); queryCode(err) != "unknown_strategy" {
		t.Fatalf("err = %v", err)
	}
}

func TestFactorSnapshotNoPanel(t *testing.T) {
	_, err := runSnapshot(t, snapshotRun(t, "s1", true), snapshotOptions{AtMS: 200})
	if queryCode(err) != "no_panel" || !strings.Contains(err.Error(), "research.panel: none") {
		t.Fatalf("err = %v", err)
	}
}

func TestFactorSnapshotColumns(t *testing.T) {
	events := snapshotRun(t, "s1", false)
	if _, err := runSnapshot(t, events, snapshotOptions{AtMS: 200}); queryCode(err) != "ambiguous_column" {
		t.Fatalf("err = %v", err)
	}
	if _, err := runSnapshot(t, events, snapshotOptions{AtMS: 200, Column: "zzz"}); queryCode(err) != "unknown_column" {
		t.Fatalf("err = %v", err)
	}
	// the negated column reverses the order: sid 9 is rank 1
	s := mustSnapshot(t, events, snapshotOptions{AtMS: 100, Column: "value"}).Strategies[0]
	if m := byID(s); *m[10].Rank != 1 || *m[9].Rank != 2 || *m[1].Quantile != 5 {
		t.Fatalf("value column = %+v %+v", m[9], m[1])
	}
}

// Without evaluation events (labels not matured) the snapshot still works; the quantile count comes from --quantiles.
func TestFactorSnapshotWithoutEvaluation(t *testing.T) {
	var kept [][]byte
	for _, line := range bytes.Split(snapshotRun(t, "s1", false), []byte("\n")) {
		if !bytes.HasPrefix(line, evaluationEventPrefix) {
			kept = append(kept, line)
		}
	}
	events := bytes.Join(kept, []byte("\n"))
	s := mustSnapshot(t, events, snapshotOptions{AtMS: 200, Column: "momentum", Quantiles: 3}).Strategies[0]
	if s.Evaluation != nil || s.Quantiles != 3 || s.QuantilesSource != "flag" || s.QuantileSummary[0].MeanReturn != nil {
		t.Fatalf("snapshot = %+v", s)
	}
	if def := mustSnapshot(t, events, snapshotOptions{AtMS: 200, Column: "momentum"}).Strategies[0]; def.Quantiles != 5 || def.QuantilesSource != "default" {
		t.Fatalf("default = %+v", def)
	}
}

// An allocation-decision carries no target weights: instruments still rank, the weights are null.
func TestFactorSnapshotAllocationDecision(t *testing.T) {
	var buf bytes.Buffer
	var sids = []int32{1, 2, 3}
	frame := fcore.Frame{DecisionTime: 100, SnapshotID: "a", Values: map[string]map[int32]fcore.Numeric{"score": {1: num(3), 2: num(1), 3: num(2)}}}
	if err := research.WritePanel(&buf, frame, []string{"score"}, sids); err != nil {
		t.Fatal(err)
	}
	buf.WriteString(`{"Kind":"allocation-decision","Version":1,"DecisionTime":100,"Portfolio":{"version":1,"spec":{"StrategyID":"a1","SnapshotID":"a"},"allocations":{}}}` + "\n")
	s := mustSnapshot(t, buf.Bytes(), snapshotOptions{AtMS: 100}).Strategies[0]
	if s.StrategyID != "a1" || s.WeightsAvailable || s.Column != "score" || s.Instruments[0].SID != 1 || s.Instruments[0].Weight != nil {
		t.Fatalf("snapshot = %+v", s)
	}
}

func TestFactorSnapshotCommand(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(dir+"/events.jsonl", snapshotRunAt(t, "s1", false, 1_700_000_000_000), 0o644); err != nil {
		t.Fatal(err)
	}
	run := func(args ...string) (string, error) {
		cmd := NewFactorSnapshot()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&out)
		cmd.SetArgs(args)
		err := cmd.Execute()
		return out.String(), err
	}
	out, err := run(dir, "--at", "1700000000250", "--column", "momentum", "--json")
	if err != nil || !strings.Contains(out, `"decision_time":1700000000200`) {
		t.Fatalf("out = %s err = %v", out, err)
	}
	if _, err := run(dir, "--json"); err == nil {
		t.Fatal("--at is required")
	}
	if _, err := run(dir, "--at", "not a time", "--json"); err == nil {
		t.Fatal("bad --at must fail")
	}
}

// A strategy that rebalances every few bars writes decisions without a portfolio in between. They belong to the
// strategy, with their evaluation, whether the event names it or (older runs) only the rebalances do.
func TestFactorSnapshotDecisionWithoutPortfolio(t *testing.T) {
	for _, tag := range []string{`"StrategyID":"s1",`, ""} {
		var lines []string
		for _, line := range strings.Split(string(snapshotRun(t, "s1", false)), "\n") {
			if strings.HasPrefix(line, `{"Kind":"decision","DecisionTime":200`) {
				line = `{"Kind":"allocation-decision","Version":1,` + tag + `"DecisionTime":200,"Diagnostics":null,"Portfolio":null}`
			}
			lines = append(lines, line)
		}
		out := mustSnapshot(t, []byte(strings.Join(lines, "\n")), snapshotOptions{AtMS: 200, Column: "momentum"})
		if len(out.Strategies) != 1 {
			t.Fatalf("tag %q: %d strategies", tag, len(out.Strategies))
		}
		s := out.Strategies[0]
		if s.StrategyID != "s1" || s.DecisionTime != 200 || s.PreviousDecisionTime == nil || *s.PreviousDecisionTime != 100 {
			t.Fatalf("tag %q: %+v", tag, s)
		}
		if s.Evaluation == nil || s.QuantilesSource != "evaluation" || s.WeightsAvailable {
			t.Fatalf("tag %q: evaluation %+v source %s weights %v", tag, s.Evaluation, s.QuantilesSource, s.WeightsAvailable)
		}
	}
}
