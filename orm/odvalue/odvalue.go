// Package odvalue values the price-times-quantity reads of strategy-facing orders with the order's own valuation
// terms (ormo.OrderLedger): an inverse contract is worth its face / price in the settlement currency.
package odvalue

import "github.com/banbox/banbot/orm/ormo"

// Value is od.Notional(price, qty) for an inverse order, else linear, the price-times-quantity value the caller
// computes for linear and spot orders (kept so that their numbers do not change).
func Value(od *ormo.InOutOrder, price, qty, linear float64) float64 {
	if l := od.Ledger(); l != nil && l.Inverse {
		return od.Notional(price, qty)
	}
	return linear
}

// AveragePrice is the price at which qty is worth value (a sum of Notional values): value / qty, or
// qty x multiplier / value for an inverse order. A linear value/qty does not divide by the contract multiplier (the
// callers' behaviour for linear orders is unchanged). It is 0 when qty (or, inverse, value) is not positive.
func AveragePrice(od *ormo.InOutOrder, value, qty float64) float64 {
	if qty <= 0 {
		return 0
	}
	if l := od.Ledger(); l != nil && l.Inverse {
		if value <= 0 {
			return 0
		}
		return od.Notional(1, qty) / value
	}
	return value / qty
}
