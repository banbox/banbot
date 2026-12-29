package orders

import "testing"

// A review's stop that is still unsent is not loosened by a newer edit merged with it; a tighter one replaces it and
// keeps the floor for the edits after.
func TestHubEditKeepsReviewStopWhenMerged(t *testing.T) {
	for _, short := range []bool{false, true} {
		side := 1.0
		if short {
			side = -1
		}
		at := func(d float64) float64 { return 100 - side*d }
		stop := func(price, rate float64) HubEdit { return HubEdit{StopLoss: &HubEditTrigger{Price: price, Rate: rate}} }
		review := HubEdit{StopLoss: &HubEditTrigger{Price: at(4), Floor: at(4), Short: short}}
		for name, looser := range map[string]HubEdit{"wider": stop(at(10), 0), "removed": stop(0, 0), "partial": stop(at(3), 0.5)} {
			if got := review.then(looser).StopLoss; got.Price != at(4) {
				t.Errorf("short %v %s: %+v", short, name, got)
			}
		}
		got := review.then(stop(at(2), 0)).then(stop(at(3), 0))
		if got.StopLoss.Price != at(3) || got.StopLoss.Floor != at(4) {
			t.Errorf("short %v tighter: %+v", short, got.StopLoss)
		}
		if got = got.then(stop(at(9), 0)); got.StopLoss.Price != at(3) {
			t.Errorf("short %v loosened after tightening: %+v", short, got.StopLoss)
		}
	}
}
