package strat

import (
	"testing"

	ta "github.com/banbox/banta"
)

// In a live run the close of the job's own bar is a price to size from only while it is within the freshness
// bound; a back-test reads it at any simulated age.
func TestBarCloseIsAPriceOnlyWhileCurrent(t *testing.T) {
	env := &ta.BarEnv{TimeStop: 1_000_000}
	for _, c := range []struct {
		now, bound int64
		want       bool
	}{{1_000_000, 300_000, true}, {1_300_000, 300_000, true}, {1_300_001, 300_000, false}, {99_000_000, 0, true}} {
		if got := barCloseCurrent(env, c.now, c.bound); got != c.want {
			t.Fatalf("now %d bound %d = %v, want %v", c.now, c.bound, got, c.want)
		}
	}
}
