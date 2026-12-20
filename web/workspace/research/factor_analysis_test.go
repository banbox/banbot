package research

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/research"
)

func valid(v float64) fcore.Numeric { return fcore.Numeric{Value: v, Validity: fcore.Valid} }

// factorTestJob writes a finished job directory whose output holds one evaluation event per decision.
func factorTestJob(t *testing.T, output string) (*FactorJobs, string) {
	t.Helper()
	data := t.TempDir()
	id := strings.Repeat("A", 26)
	dir := filepath.Join(data, "factor-research", id)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "status.json"), []byte(`{"id":"`+id+`","status":"done"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "output.jsonl"), []byte(output), 0o600); err != nil {
		t.Fatal(err)
	}
	return NewFactorJobs(true, FactorDeps{DataDir: func() string { return data }}), id
}

func TestFactorAnalysisServesResearchAnalysis(t *testing.T) {
	var out strings.Builder
	out.WriteString("diagnostic line\n")
	for i, at := range []int64{100, 200} {
		report := research.Report{DecisionTime: at, AsOf: at + 10, Columns: map[string]research.ColumnMetrics{"momentum": {
			Labels: map[string]research.LabelMetrics{"r10": {HorizonMS: 10, Pairs: 6, IC: valid(0.1 * float64(i+1)), RankIC: valid(0.2),
				QuintileReturns: []fcore.Numeric{valid(0.01), valid(0.02), valid(0.03)}}},
		}}}
		line, err := json.Marshal(struct {
			Kind, StrategyID string
			Report           research.Report
		}{"evaluation", "s1", report})
		if err != nil {
			t.Fatal(err)
		}
		out.Write(line)
		out.WriteByte('\n')
	}
	jobs, id := factorTestJob(t, out.String())
	got, err := jobs.Analysis(id)
	if err != nil {
		t.Fatal(err)
	}
	if got.Quantiles != 3 || len(got.Strategies) != 1 || got.Strategies[0].StrategyID != "s1" || got.Strategies[0].Decisions != 2 {
		t.Fatalf("unexpected analysis: %+v", got)
	}
	label := got.Strategies[0].Columns[0].Labels[0]
	if len(label.QuantileMeans) != 3 || label.MeanIC == nil || *label.MeanIC < 0.1499 || *label.MeanIC > 0.1501 {
		t.Fatalf("quantile means or mean IC wrong: %+v", label)
	}
}

func TestFactorAnalysisRefusals(t *testing.T) {
	jobs, id := factorTestJob(t, "{\"Kind\":\"evaluation\",\"Report\":{\"Columns\":3}}\n")
	if _, err := jobs.Analysis(id); err == nil || !strings.Contains(err.Error(), "unreadable") {
		t.Fatalf("a bad evaluation row must be refused: %v", err)
	}
	if _, err := jobs.Analysis("short"); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("an unknown job must be refused: %v", err)
	}
	disabled := NewFactorJobs(false, FactorDeps{})
	if _, err := disabled.Analysis(id); err == nil || !strings.Contains(err.Error(), "disabled") {
		t.Fatalf("a disabled switch must be refused: %v", err)
	}
	empty, id2 := factorTestJob(t, "")
	got, err := empty.Analysis(id2)
	if err != nil || got.Strategies == nil || len(got.Strategies) != 0 {
		t.Fatalf("a job without evaluations yields an empty strategy list: %+v %v", got, err)
	}
}
