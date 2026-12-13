package ledger

import (
	"math"
)


func isFinite(v float64) bool { return !math.IsNaN(v) && !math.IsInf(v, 0) }


// Funding, fill-cost and write-off rules of a strategy sleeve. Both Ledger implementations (the float64 Sleeve
// and the dnum BookLedger) call these functions for every decision that is not arithmetic: which interval an
// accrual covers, when the net-funding floor applies, which side slippage hurts, which instruments never pay
// perpetual funding. They differ only in the number type used to compute the amounts.

const (
	// MaxFundingAccrualMS caps one accrual step so a data hole is not charged as continuous holding (positions
	// across holes are PIT-exited anyway).
	MaxFundingAccrualMS = 3 * 24 * 3600 * 1000
	// FundingYearMS is the year the approximate funding APR (percent per year) is prorated on.
	FundingYearMS = 365.25 * 24 * 3600 * 1000
)


// FundingAccrualMS returns the length of the interval to bill for an instrument whose last mark is at markAtMS,
// ending at endMS. billedTo/billed is the time its funding is already billed up to when it has no mark of its own.
// ok is false when nothing is due.
func FundingAccrualMS(markAtMS, endMS, billedTo int64, billed bool) (dtMS int64, ok bool) {
	from := markAtMS
	if billed {
		from = max(from, billedTo)
	}
	if endMS <= from {
		return 0, false
	}
	return min(endMS-from, MaxFundingAccrualMS), true
}


// FundingNetUnfloored reports whether a new signed term is booked as is: both the running sum before and after
// are non-negative, so the max(0, sum) floor is not involved. Otherwise the booked change is
// max(net, 0) - max(prev, 0).
func FundingNetUnfloored(prevNonNegative, netNonNegative bool) bool {
	return prevNonNegative && netNonNegative
}


// FundingExempt reports whether an instrument never accrues perpetual funding: unleveraged spot.
func FundingExempt(spot bool) bool { return spot }


// ShortForbidden reports whether a signed target quantity is refused: spot cannot be sold short.
func ShortForbidden(spot bool, qty float64) bool { return spot && qty < 0 }


// SlipDirection is the sign slippage moves the fill price in for a signed quantity change: buys pay more
// (+1), sells receive less (-1), no trade none.
func SlipDirection(delta float64) int {
	switch {
	case delta > 0:
		return 1
	case delta < 0:
		return -1
	}
	return 0
}


// ValidCosts reports whether a fee rate and a slippage fraction are usable.
func ValidCosts(fee, slip float64) bool {
	return fee >= 0 && slip >= 0 && slip < 1 && isFinite(fee) && isFinite(slip)
}


// WriteOffNAV is the NAV of a liquidated sleeve: limited liability, the part of a negative NAV below zero is not
// carried.
const WriteOffNAV = 0.0
