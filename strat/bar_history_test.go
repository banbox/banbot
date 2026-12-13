package strat

import (
	"math/rand"
	"testing"
)

// The run-length span history must hold exactly the spans the plain slice held, trims included.
func TestBarHistoryRunsMatchThePlainHistory(t *testing.T) {
	for seed := int64(1); seed <= 8; seed++ {
		rng := rand.New(rand.NewSource(seed))
		st := &BarHistory{}
		var plain []barSpan
		barNum, start := 0, int64(1_000_000)
		width := int64(60_000)
		for n := 0; n < 20000; n++ {
			switch rng.Intn(40) {
			case 0: // a gap in time
				start += int64(rng.Intn(500)) * 60_000
			case 1: // a gap in bar numbers
				barNum += 1 + rng.Intn(3)
			case 2: // another bar length
				width = int64(1+rng.Intn(5)) * 60_000
			case 3: // time stands still or steps back (never produced by a feed, but must stay exact)
				start -= int64(rng.Intn(3)) * 60_000
			}
			barNum++
			sp := barSpan{barNum: barNum, startMS: start, stopMS: start + width}
			start += width
			st.addSpanLocked(sp)
			plain = append(plain, sp)
			if len(plain) > maxBarHistory {
				excess := len(plain) - trimBarHistoryTo
				copy(plain, plain[excess:])
				plain = plain[:trimBarHistoryTo]
			}
			if n%97 == 0 || n > 19990 {
				var got []barSpan
				for ri := range st.runs {
					for i := 0; i < st.runs[ri].n; i++ {
						got = append(got, st.runs[ri].span(i))
					}
				}
				if len(got) != len(plain) || st.count != len(plain) {
					t.Fatalf("seed %d bar %d: %d spans (count %d), want %d", seed, n, len(got), st.count, len(plain))
				}
				for i := range got {
					if got[i] != plain[i] {
						t.Fatalf("seed %d bar %d span %d: %+v, want %+v", seed, n, i, got[i], plain[i])
					}
				}
			}
		}
	}
}
