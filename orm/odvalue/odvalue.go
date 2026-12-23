// Package odvalue reads prices back from the values of strategy-facing orders with the order's own valuation
// terms (ormo.OrderLedger): contract multiplier, and inverse contracts (face / price).
package odvalue

import "github.com/banbox/banbot/orm/ormo"

// AveragePrice is the price at which qty is worth value (a sum of Notional values): value / (qty x multiplier),
// or qty x multiplier / value for an inverse order. It is 0 when qty (or, inverse, value) is not positive.
func AveragePrice(od *ormo.InOutOrder, value, qty float64) float64 {
	if qty <= 0 {
		return 0
	}
	l := od.Ledger()
	if l != nil && l.Inverse {
		if value <= 0 {
			return 0
		}
		return od.Notional(1, qty) / value
	}
	if l != nil && l.Multiplier > 0 {
		return value / qty / l.Multiplier
	}
	return value / qty
}
