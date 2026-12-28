package advice

import (
	"testing"

	llm "github.com/banbox/banbot/llm/advice"
	"github.com/banbox/banbot/orm/ormo"
)

// A proposed entry is judged by whether its order won, and has nothing it could differ from.
func TestScoreProposals(t *testing.T) {
	closed := map[string]*ormo.InOutOrder{
		"k1": closedOrder(1, -10, -0.1, 100, 90, false, 900),
		"k2": closedOrder(2, 20, 0.2, 100, 120, false, 900),
	}
	records := []llm.Record{reviewRecord("a", llm.KindPropose), reviewRecord("b", llm.KindPropose), reviewRecord("c", llm.KindPropose)}
	rows := []llm.Outcome{
		{ID: "1", RecordID: "a", Act: llm.EffectPassed, Ratio: 0.5, OrderRef: llm.OrderRef{ID: "1", HistoryKey: "k1"}},
		{ID: "2", RecordID: "b", Act: llm.EffectReduced, Ratio: 0.25, OrderRef: llm.OrderRef{ID: "2", HistoryKey: "k2"}},
		{ID: "3", RecordID: "c", Act: llm.EffectBlocked, Reason: "bar_expired"},
		{ID: "4", RecordID: "c", Act: llm.EffectPassed, Ratio: 1, Hypothetical: true},
	}
	groups := scoreRecords(records, rows, links{closed: closed, open: map[string]bool{}}, true)
	if len(groups) != 1 {
		t.Fatalf("%+v", groups)
	}
	g := groups[0]
	if g.Entries != 4 || g.Blocked != 1 || g.Unlinked != 0 || g.Followed.Samples != 2 || g.Followed.Wins != 1 || g.Followed.Judged != 2 ||
		g.Followed.MeanProfitRateDiff != nil || g.Followed.ProfitDiff != nil || g.IfEnforced.Samples != 0 {
		t.Fatalf("%+v", g)
	}
}
