package runtime

import (
	"testing"

	"github.com/banbox/banbot/strat"
)

// A take-profit ladder fires one rung per observed bar: the rung that follows is re-armed from the next bar's
// quote, also when the first bar already reached it. This is the timing of the removed replay-only manager too.
func TestReplayLadderFiresOneRungPerObservedBar(t *testing.T) {
	f := newSharedTriggerFixture(t)
	f.entry(t, &strat.EnterReq{Tag: "ladder", Amount: 1, TakeProfits: []strat.TakeProfitTarget{
		{Price: 105, ExitRate: 0.5, Tag: "tp1"}, {Price: 110, ExitRate: 0.5, Tag: "tp2"},
	}})
	f.observe(t, 111, 2)
	if got := f.steps(t); got != 5 {
		t.Fatalf("first bar must fill only the first rung: %d steps left", got)
	}
	f.observe(t, 111, 3)
	if got := f.steps(t); got != 0 {
		t.Fatalf("next bar must fill the second rung: %d steps left", got)
	}
}
