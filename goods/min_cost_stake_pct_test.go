package goods

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banexg"
)

// stake_pct overrides stake_amount, so a zero or stale stake_amount must not drop pairs at selection.
func TestMinCostFilterStakePct(t *testing.T) {
	venue := &minCostVenue{markets: banexg.MarketMap{"ETH/USDT:USDT": {Symbol: "ETH/USDT:USDT", Type: banexg.MarketLinear, Linear: true,
		Quote: "USDT", Settle: "USDT", Limits: banexg.MarketLimits{Cost: banexg.LimitRange{Min: 20}}}}}
	vols := []*SymbolVol{{Symbol: "ETH/USDT:USDT", Price: 2000}}
	for _, c := range []struct {
		name            string
		amount, pct, up float64
		keep            bool
	}{
		{"pct without stake_amount", 0, 0.5, 500, true},
		{"pct overrides a small stake_amount", 1, 0.5, 0, true},
		{"the cap still bounds it", 0, 0.5, 10, false},
		{"no pct", 10, 0, 0, false},
	} {
		cfg := &config.Config{StakeAmount: c.amount, StakePct: c.pct, MaxStakeAmt: c.up}
		got, _ := filterByMinCostWithRuntime(venue, vols, cfg, false)
		if keep := slices.Contains(got, "ETH/USDT:USDT"); keep != c.keep {
			t.Errorf("%s: kept=%v", c.name, keep)
		}
	}
}
