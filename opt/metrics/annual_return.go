package metrics

import "math"

// AnnualReturnMethod names the one definition of the annualised return of reports: the geometric (CAGR) return
// over the observation days, scaled to a year of annualDays observation days:
//
//	(product of (1 + dailyReturn)) ^ (annualDays / observationDays) - 1
//
// The observation days and annualDays are the ones Sharpe / Sortino use (AnnualFactor, ObservationReturns), so a
// 242 day market compounds over 242 periods a year and a 24x7 market over 365.
const AnnualReturnMethod = "cagr_observation_days"

// MinAnnualReturnDays is the smallest number of observation days an annualised return is reported for. A shorter
// run would be extrapolated by a power above annualDays/30 (a 1% week of a 24x7 market reads as 68% a year).
const MinAnnualReturnDays = 30

// Reasons an AnnualReturn has no value.
const (
	AnnualReasonNoObservations = "no_observations" // no observation-day return at all
	AnnualReasonTooShort       = "too_short"       // fewer than MinAnnualReturnDays observation days
	AnnualReasonTotalLoss      = "total_loss"      // the equity reached zero or less on an observation day (loss >= 100%)
	AnnualReasonNoAnnualDays   = "no_annual_days"  // annualDays is not a positive finite number
	AnnualReasonOverflow       = "overflow"        // the compounded rate is not a finite number
)

// AnnualReturn is the annualised return of a series of observation-day returns with its convention. Rate is nil
// exactly when Reason is set: a number is only given where the definition holds.
type AnnualReturn struct {
	Rate       *float64 // fraction per year (0.12 = 12%); nil with Reason
	Days       int      // observation days: the number of returns
	AnnualDays float64  // observation days per year the rate is scaled to
	Method     string   // AnnualReturnMethod
	Reason     string   // why Rate is nil, "" otherwise
}

// Pct is Rate in percent (nil when Rate is).
func (a AnnualReturn) Pct() *float64 {
	if a.Rate == nil {
		return nil
	}
	pct := *a.Rate * 100
	return &pct
}

// AnnualReturnOf annualises observation-day returns (detail.json dailyReturns, or a portfolio composed from
// several of them) with annualDays observation days per year, by AnnualReturnMethod. No value is given, with the
// reason, for an empty series, for fewer than MinAnnualReturnDays returns, when a return is -100% or worse (the
// equity cannot compound from zero), and for an annualDays that is not positive.
func AnnualReturnOf(returns []float64, annualDays float64) AnnualReturn {
	out := AnnualReturn{Days: len(returns), AnnualDays: annualDays, Method: AnnualReturnMethod}
	switch {
	case len(returns) == 0:
		out.Reason = AnnualReasonNoObservations
		return out
	case !(annualDays > 0) || math.IsInf(annualDays, 0):
		out.Reason = AnnualReasonNoAnnualDays
		return out
	}
	logSum := 0.0
	for _, r := range returns {
		if !(1+r > 0) { // also NaN
			out.Reason = AnnualReasonTotalLoss
			return out
		}
		logSum += math.Log1p(r)
	}
	if len(returns) < MinAnnualReturnDays {
		out.Reason = AnnualReasonTooShort
		return out
	}
	rate := math.Expm1(logSum * annualDays / float64(len(returns)))
	if math.IsInf(rate, 0) || math.IsNaN(rate) {
		out.Reason = AnnualReasonOverflow
		return out
	}
	out.Rate = &rate
	return out
}
