package engine

import (
	"testing"

	"github.com/banbox/banbot/strat"
)

func TestWithDecisionTFScopesTheCallback(t *testing.T) {
	job := Of(&strat.StratJob{Strat: &strat.TradeStrat{}})
	if tf := job.DecisionTF(); tf != "" {
		t.Fatalf("decision timeframe outside a callback = %q", tf)
	}
	job.WithDecisionTF("1m", func() {
		if tf := job.DecisionTF(); tf != "1m" {
			t.Fatalf("in the callback = %q, want 1m", tf)
		}
		job.WithDecisionTF("5m", func() {
			if tf := job.DecisionTF(); tf != "5m" {
				t.Fatalf("nested = %q, want 5m", tf)
			}
		})
		if tf := job.DecisionTF(); tf != "1m" {
			t.Fatalf("after the nested callback = %q, want 1m", tf)
		}
	})
	if tf := job.DecisionTF(); tf != "" {
		t.Fatalf("after the callback = %q, want empty", tf)
	}
}
