package opt

import (
	"math"
	"testing"
)

// drive replays the sampling protocol of BackTest.FeedDataSeries over bars of several symbols (one bar time after
// the other, symbols in the given order) with a toy mark-to-market book: the equity is the cash plus size*mark per
// symbol, a mark moves when the symbol's bar is fed. It returns the logged (stamp, equity) pairs.
func driveSampling(legacy bool, order [][]int, closes [][]float64, size []float64) (stamps []int64, eq []float64) {
	const step = int64(86400000)
	marks := make([]float64, len(size))
	for i := range marks {
		marks[i] = closes[i][0]
	}
	equity := func() float64 {
		v := 1000.0
		for i, m := range marks {
			v += size[i] * (m - closes[i][0])
		}
		return v
	}
	var slot slotSampler
	lastTime := int64(0)
	flush := func() {
		if _, stamp, ok := slot.take(); ok {
			stamps, eq = append(stamps, stamp), append(eq, equity())
		}
	}
	for k := range order {
		end := int64(k+1) * step
		for n, sym := range order[k] {
			if !legacy && slot.due(end) {
				flush()
			}
			newSlot := end > lastTime // BackTestLite: the first bar of a bar time asks for a check
			if newSlot {
				lastTime = end
			}
			marks[sym] = closes[sym][k+1] // the bar is fed
			if newSlot && n == 0 {
				if legacy {
					stamps, eq = append(stamps, end), append(eq, equity())
				} else {
					slot.arm(end-step, end)
				}
			}
		}
	}
	flush() // the end of the run, before the positions are closed
	return stamps, eq
}

func TestEquitySamplingMarksEveryBarAtItsClose(t *testing.T) {
	closes := [][]float64{{100, 110, 121, 100, 90}, {50, 45, 60, 70, 40}} // symbol 0 and 1, close of bar k at index k+1
	size := []float64{10, -20}
	order := [][]int{{1, 0}, {0, 1}, {1, 0}, {0, 1}}
	want := func(k int) float64 { return 1000 + size[0]*(closes[0][k+1]-100) + size[1]*(closes[1][k+1]-50) }
	stamps, eq := driveSampling(false, order, closes, size)
	if len(eq) != 4 {
		t.Fatalf("samples = %d, want one per bar time", len(eq))
	}
	for k := range eq {
		if stamps[k] != int64(k+1)*86400000 || math.Abs(eq[k]-want(k)) > 1e-9 {
			t.Fatalf("bar time %d: stamp %d equity %v, want every symbol at the bar's close = %v", k, stamps[k], eq[k], want(k))
		}
	}
	// bt_legacy_equity_sampling: right after the first bar, the other symbol is still at the previous close
	_, old := driveSampling(true, order, closes, size)
	if len(old) != 4 {
		t.Fatalf("legacy samples = %d", len(old))
	}
	lagged := 0
	for k := range old {
		if math.Abs(old[k]-want(k)) > 1e-9 {
			lagged++
		}
	}
	if lagged == 0 {
		t.Fatal("fixture: the legacy sampling never lagged")
	}
}

func TestSlotSamplerLifecycle(t *testing.T) {
	var s slotSampler
	if s.due(10) {
		t.Fatal("an empty sampler is never due")
	}
	s.arm(5, 10)
	if s.due(10) || !s.due(11) {
		t.Fatal("due only for a later bar time")
	}
	if a, b, ok := s.take(); !ok || a != 5 || b != 10 {
		t.Fatalf("take = %d %d %v", a, b, ok)
	}
	if _, _, ok := s.take(); ok {
		t.Fatal("take twice")
	}
}
