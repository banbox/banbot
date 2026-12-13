package backtest

import (
	"testing"

	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
)

func TestPageFactorTimelineCutsToLimit(t *testing.T) {
	tl := report.FactorTimeline{Decisions: make([]report.FactorDecision, 5), More: true}
	out := pageFactorTimeline(tl, 10, 2)
	if len(out.Decisions) != 2 || !out.More || out.NextCursor != op.IntCursor(12) {
		t.Fatalf("cut page: %+v", out)
	}
	last := pageFactorTimeline(report.FactorTimeline{Decisions: make([]report.FactorDecision, 2)}, 10, 50)
	if last.More || last.NextCursor != "" {
		t.Fatalf("last page: %+v", last)
	}
}
