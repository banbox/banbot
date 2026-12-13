package research

import (
	"math"
	"math/rand"
	"testing"
)

// The lifecycle drawdown is the stats package's maximum drawdown of the cumulative PnL path, bit for bit the
// running peak-minus-PnL maximum it replaced (the path starts at 0, so a leading loss counts).
func TestLifecycleMaxDrawdownMatchesRunningPeak(t *testing.T) {
	rng := rand.New(rand.NewSource(7))
	for round := 0; round < 200; round++ {
		n := 1 + rng.Intn(40)
		trades := make([]TradeLifecycle, n)
		for i := range trades {
			trades[i] = TradeLifecycle{SID: 1, EntryAt: int64(i*10 + 1), ExitRequestedAt: int64(i*10 + 2), ExitAt: int64(i*10 + 3),
				GrossReturn: (rng.Float64() - .55) * 0.05, Fees: rng.Float64() * 0.001, Slippage: rng.Float64() * 0.001}
		}
		peak, pnl, want := 0.0, 0.0, 0.0
		for _, r := range trades {
			pnl += r.GrossReturn - r.Fees - r.Slippage - r.Impact - r.Funding
			peak = max(peak, pnl)
			want = max(want, peak-pnl)
		}
		rep, err := SummarizeLifecycles(trades)
		if err != nil {
			t.Fatal(err)
		}
		if math.Float64bits(rep.Total.MaxDrawdown) != math.Float64bits(want) {
			t.Fatalf("round %d: %v want %v", round, rep.Total.MaxDrawdown, want)
		}
	}
}
