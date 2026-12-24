package engine

import (
	"testing"

	"github.com/banbox/banbot/strat"
)

// An account that cannot be valued still closes flat targets and opposite legs; nothing is sized from it.
func TestRebalanceStaleEquityStillCloses(t *testing.T) {
	h := newRebalanceTestHarness(t, 10000, []symbolSpec{{"A/USDT:USDT", 100, 2}, {"B/USDT:USDT", 100, 2}, {"C/USDT:USDT", 100, 2}})
	h.rebalance(h.jobs, map[string]float64{"A/USDT:USDT": 0.3, "B/USDT:USDT": 0.3, "C/USDT:USDT": 0.2}, strat.BatchRebalanceOpts{})
	h.applySimFills(t)
	h.metrics.Stale = true
	res := h.rebalance(h.jobs, map[string]float64{"B/USDT:USDT": -0.3, "C/USDT:USDT": 0.6}, strat.BatchRebalanceOpts{})
	if res.ClosedCount != 2 || res.ReducedCount+res.OpenedCount+res.ScaledInCount+res.ErrorCount != 0 {
		t.Fatalf("result = %+v", res)
	}
	for _, a := range res.Actions {
		if a.Symbol == "C/USDT:USDT" || a.Kind != strat.RebalanceActionClose {
			t.Fatalf("action = %+v", a)
		}
	}
}
