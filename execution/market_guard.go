package execution

import (
	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rule"
)

// MarketState is what a simulated matcher is told about an instrument at the moment it matches. Every field
// comes from the caller's data (the bar's limit_up / limit_down columns, the instrument status of the day,
// the calendar session at the matching time); the matcher reads no clock and no exchange name.
type MarketState struct {
	LimitUp, LimitDown float64 // the day's price band, 0 = that side unknown
	Status             string  // rule.Status*, "" = normally tradable
	// Session is the calendar session kind at the matching time (calendar.Kind*). OutOfSession says the
	// time is in no session of the instrument's calendar. Both zero: session unknown, treated as continuous.
	Session      string
	OutOfSession bool
}

// SessionState fills the session part of a MarketState from a calendar. A nil calendar leaves it unknown.
func (m MarketState) SessionState(cal *calendar.Calendar, atMS int64) MarketState {
	if cal == nil {
		return m
	}
	if session, ok := cal.SessionAt(atMS); ok {
		m.Session, m.OutOfSession = session.Kind, false
	} else {
		m.Session, m.OutOfSession = "", true
	}
	return m
}

// BarLimits reads the day's price band from a series row: the limit_up / limit_down extension columns of
// DataSeries.Values. Missing or non-numeric columns leave that side unknown.
func BarLimits(values map[string]any) (limitUp, limitDown float64) {
	return valueFloat(values["limit_up"]), valueFloat(values["limit_down"])
}

func valueFloat(v any) float64 {
	switch n := v.(type) {
	case float64:
		return n
	case float32:
		return float64(n)
	case int64:
		return float64(n)
	case int:
		return float64(n)
	case dnum.Dec:
		return n.InexactFloat64()
	}
	return 0
}

// FillVerdict is a matcher guard's decision about one would-be fill.
type FillVerdict uint8

const (
	FillAllowed  FillVerdict = iota
	FillDeferred             // no fill now; the order stays working (limit lock, auction, closed session)
	FillRefused              // the order cannot be accepted at all (suspended, close-only)
)

// Guard codes beyond the rule.Reason codes.
const (
	GuardOutOfSession = "out_of_session"
	GuardAuction      = "auction"
)

// GuardFill decides whether a simulated fill of the instrument on side at price may happen in state.
// Instruments without a rule set are always allowed. The code is a rule.Reason code or a Guard* code.
//
//   - suspended, or close-only for an opening order: refused;
//   - outside every session, or in a session the rule set closes: deferred;
//   - call auction: deferred here (the matcher fills collected orders at the auction's single price, which
//     a bar matcher takes as the next continuous price);
//   - price outside the band, a buy at the upper limit or a sell at the lower limit under the lock rule:
//     deferred.
func (i Instrument) GuardFill(side OrderSide, opening bool, price float64, state MarketState) (FillVerdict, string) {
	if i.Rules == nil {
		return FillAllowed, ""
	}
	if why := rule.StatusReason(state.Status, opening); why != rule.OK {
		return FillRefused, why.String()
	}
	if state.OutOfSession {
		return FillDeferred, GuardOutOfSession
	}
	if state.Session != "" {
		switch i.Rules.SessionMode(state.Session) {
		case rule.SessionClosed:
			return FillDeferred, GuardOutOfSession
		case rule.SessionAuction:
			return FillDeferred, GuardAuction
		}
	}
	rs := rule.Buy
	if side == Sell {
		rs = rule.Sell
	}
	if why := i.Rules.FillBlocked(rs, price, state.LimitUp, state.LimitDown, 0); why != rule.OK {
		return FillDeferred, why.String()
	}
	return FillAllowed, ""
}

// MatchPendingGuarded is MatchPending for a rule-bound instrument: the bar match stands only if the guard
// allows a fill at the matched price. values is the bar's DataSeries.Values row (price band columns);
// state carries status and session and may already carry a band, which the row overrides when present.
// A deferred or refused match returns matched=false with the verdict and its code; the order stays with
// the caller, exactly as an unmatched one.
func (p OHLCProfile) MatchPendingGuarded(inst Instrument, bar *orm.SeriesOHLCV, values map[string]any, order OHLCOrder, tfSecs int, netCost float64, state MarketState) (fill OHLCFill, matched bool, verdict FillVerdict, code string) {
	fill, matched = p.MatchPending(bar, order, tfSecs, netCost)
	if !matched {
		return fill, false, FillAllowed, ""
	}
	if up, down := BarLimits(values); up > 0 || down > 0 {
		if up > 0 {
			state.LimitUp = up
		}
		if down > 0 {
			state.LimitDown = down
		}
	}
	side := Sell
	if order.IsBuy {
		side = Buy
	}
	if verdict, code = inst.GuardFill(side, order.Enter, fill.Price, state); verdict != FillAllowed {
		return fill, false, verdict, code
	}
	return fill, true, FillAllowed, ""
}

// LiquidationDue is the rule-driven liquidation test for one account valuation: only margined positions
// can be liquidated, and only against the maintenance margin their rule sets declare. A cash account
// (stocks, bonds, crypto spot) has no maintenance margin and is never liquidated; an unavailable valuation
// is an error, not a liquidation.
func LiquidationDue(value AccountValue) (bool, error) { return value.LiquidationDue() }
