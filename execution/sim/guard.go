package sim

import (
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm"
)

// MatchPendingGuarded is MatchPending for a rule-bound instrument: the bar match stands only if the guard
// allows a fill at the matched price. values is the bar's DataSeries.Values row (price band columns);
// state carries status and session and may already carry a band, which the row overrides when present.
// A deferred or refused match returns matched=false with the verdict and its code; the order stays with
// the caller, exactly as an unmatched one.
func (p OHLCProfile) MatchPendingGuarded(inst execution.Instrument, bar *orm.SeriesOHLCV, values map[string]any, order OHLCOrder, tfSecs int, netCost float64, state execution.MarketState) (fill OHLCFill, matched bool, verdict execution.FillVerdict, code string) {
	fill, matched = p.MatchPending(bar, order, tfSecs, netCost)
	if !matched {
		return fill, false, execution.FillAllowed, ""
	}
	if up, down := execution.BarLimits(values); up > 0 || down > 0 {
		if up > 0 {
			state.LimitUp = up
		}
		if down > 0 {
			state.LimitDown = down
		}
	}
	side := execution.Sell
	if order.IsBuy {
		side = execution.Buy
	}
	if verdict, code = inst.GuardFill(side, order.Enter, fill.Price, state); verdict != execution.FillAllowed {
		return fill, false, verdict, code
	}
	return fill, true, execution.FillAllowed, ""
}
