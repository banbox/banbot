package chanlab

import (
	"fmt"

	"github.com/banbox/banbot/pkg/stats"
)

// WinnerMinusLoserReturn uses portfolio memberships determined at the previous
// close: positive lookback returns are winners, negative returns losers, exact
// zero excluded. Each side is equal-dollar; return is winner average minus loser
// average (gross-two factor convention). Missing either side is an invalid factor.
func WinnerMinusLoserReturn(previous, current, lookback []float64) (float64, error) {
	if len(previous) == 0 || len(previous) != len(current) || len(current) != len(lookback) {
		return 0, fmt.Errorf("chan: invalid UMD dimensions")
	}
	winners, losers := 0, 0
	up, down := 0.0, 0.0
	for i, p := range previous {
		if !stats.IsFinite(p) || p <= 0 || !stats.IsFinite(current[i]) || current[i] <= 0 || !stats.IsFinite(lookback[i]) || lookback[i] <= 0 {
			return 0, fmt.Errorf("chan: positive finite UMD prices required")
		}
		ret := current[i]/p - 1
		if !stats.IsFinite(ret) {
			return 0, fmt.Errorf("chan: UMD return overflow")
		}
		if p > lookback[i] {
			winners++
			up += ret
		} else if p < lookback[i] {
			losers++
			down += ret
		}
	}
	if winners == 0 || losers == 0 {
		return 0, fmt.Errorf("chan: UMD requires both historical winners and losers")
	}
	value := up/float64(winners) - down/float64(losers)
	if !stats.IsFinite(value) {
		return 0, fmt.Errorf("chan: UMD factor overflow")
	}
	return value, nil
}
