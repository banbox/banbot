package ledger

import (
	"math"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
)

// Live pre-check of an order against what is already known about the market, shared by the roll legs of a
// continuous contract and any live path that wants to avoid sending an order the market cannot take. It reads no
// clock and no venue name: every input is data the caller holds (the latest bar's limit_up / limit_down columns
// or the venue's price-limit snapshot, the latest price, the instrument status, the calendar).
//
// Known-blocked orders are not sent (the caller defers them); anything unknown (no band, no price) is NOT blocked:
// the venue decides.

// LiveQuote is the market state of one instrument at the moment of a pre-check.
type LiveQuote struct {
	Last               float64 // latest price, 0 = unknown
	LimitUp, LimitDown float64 // the day's price band, 0 = that side unknown
	Status             string  // rule.Status*, "" = normally tradable
}

// PreCheck decides whether an order on side (opening or reducing) is worth sending at atMS: it is deferred while
// the instrument is outside a tradable session (calendar), locked against the order's side at a price limit
// (the instrument's lock rule, else a last price at or beyond the side's limit), and refused while suspended
// (or close-only for an opening order). Instruments without rules use the same tests with the default lock
// semantics. The code is a rule.Reason code or a Guard* code.
func (i Instrument) PreCheck(side OrderSide, opening bool, q LiveQuote, cal *calendar.Calendar, atMS int64) (FillVerdict, string) {
	state := MarketState{LimitUp: q.LimitUp, LimitDown: q.LimitDown, Status: q.Status}.SessionState(cal, atMS)
	price := q.Last
	if !(price > 0) {
		// without a price the band cannot be compared: only status and session apply
		state.LimitUp, state.LimitDown = 0, 0
		price = 1
	}
	if i.Rules != nil {
		return i.GuardFill(side, opening, price, state)
	}
	if why := rule.StatusReason(state.Status, opening); why != rule.OK {
		return FillRefused, why.String()
	}
	if state.OutOfSession {
		return FillDeferred, GuardOutOfSession
	}
	const eps = 1e-9
	if side == Sell && state.LimitDown > 0 && price <= state.LimitDown*(1+eps) {
		return FillDeferred, rule.LimitDown.String()
	}
	if side == Buy && state.LimitUp > 0 && price >= state.LimitUp*(1-eps) {
		return FillDeferred, rule.LimitUp.String()
	}
	return FillAllowed, ""
}

// MarketableLimit prices a limit order that behaves like a market order: ticks ticks beyond ref on the
// aggressive side (up for a buy, down for a sell), clamped into the day's price band and snapped to the price
// tick, so that the price is never outside the band and never off the tick grid. ok is false when no valid
// price exists (no tick, no reference, or no tick of the grid lies inside the band).
func MarketableLimit(side OrderSide, ref float64, tick dnum.Dec, ticks int, limitUp, limitDown float64) (price float64, ok bool) {
	if !(ref > 0) || !tick.IsPositive() || math.IsNaN(ref) || math.IsInf(ref, 0) {
		return 0, false
	}
	ticks = max(ticks, 0)
	step := tick.Mul(dnum.NewFromInt(int64(ticks)))
	p := dnum.NewFromFloat(ref)
	if side == Buy {
		p = p.Add(step)
	} else {
		p = p.Sub(step)
	}
	// the grid points of the band: the lowest tick at or above the lower limit, the highest at or below the upper
	lo, hi := dnum.Zero, dnum.Zero
	hasLo, hasHi := false, false
	if limitDown > 0 {
		lo, hasLo = dnum.NewFromFloat(limitDown).Div(tick).Ceil().Mul(tick), true
	}
	if limitUp > 0 {
		hi, hasHi = dnum.NewFromFloat(limitUp).Div(tick).Floor().Mul(tick), true
	}
	if hasLo && hasHi && lo.GreaterThan(hi) {
		return 0, false
	}
	// snap to the grid on the non-aggressive side first, then clamp (the band points are on the grid)
	if side == Buy {
		p = p.Div(tick).Floor().Mul(tick)
	} else {
		p = p.Div(tick).Ceil().Mul(tick)
	}
	if hasHi && p.GreaterThan(hi) {
		p = hi
	}
	if hasLo && p.LessThan(lo) {
		p = lo
	}
	if !p.IsPositive() {
		return 0, false
	}
	return p.InexactFloat64(), true
}
