package research

import "testing"

func horizonReport(at int64, label string) Report {
	return Report{DecisionTime: at, AsOf: at + 1, Columns: map[string]ColumnMetrics{"score": {Labels: map[string]LabelMetrics{label: {HorizonMS: map[string]int64{"short": 10, "long": 100}[label], Pairs: 5, IC: number(.5), RankIC: number(.5)}}}}}
}

func TestBuildStrategyAnalysisUnmaturedHorizonIsExcludedForThatHorizonOnly(t *testing.T) {
	reports := []Report{horizonReport(100, "short"), horizonReport(100, "long"), horizonReport(200, "short"), horizonReport(300, "short")}
	got, err := BuildStrategyAnalysis("s", reports)
	if err != nil {
		t.Fatal(err)
	}
	labels := got.Columns[0].Labels
	if got.Decisions != 3 || got.Evaluations != 4 || len(labels) != 2 || labels[0].Label != "short" || labels[1].Label != "long" {
		t.Fatalf("analysis = %+v", got)
	}
	if labels[0].MaturedSections != 3 || labels[0].UnmaturedSections != 0 || labels[1].MaturedSections != 1 || labels[1].UnmaturedSections != 2 {
		t.Fatalf("short=%+v long=%+v", labels[0], labels[1])
	}
	if _, err := BuildStrategyAnalysis("s", append(reports, horizonReport(200, "short"))); err == nil {
		t.Fatal("the same label twice at one decision time must be rejected")
	}
}
