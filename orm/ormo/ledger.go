package ormo

import (
	"encoding/json"
	"math"
)

// OdInfoLedger is the Info key holding the order's OrderLedger.
const OdInfoLedger = "Ledger"

// OdInfoReject is the Info key holding the typed rejection code of an order the ledger refused
// (a rule.Reason code such as below_lot, no_short, not_sellable, or a ledger code such as insufficient_funds).
const OdInfoReject = "Reject"

// FeeItems is the itemised fee of one leg of an order, in Currency.
type FeeItems struct {
	Currency   string  `json:"currency,omitempty"`
	Commission float64 `json:"commission,omitempty"`
	Tax        float64 `json:"tax,omitempty"` // stamp duty and other transaction taxes
	Transfer   float64 `json:"transfer,omitempty"`
	Exchange   float64 `json:"exchange,omitempty"`
	Other      float64 `json:"other,omitempty"` // regulatory, clearing and unclassified components
}

// Total is the sum of the items.
func (f FeeItems) Total() float64 { return f.Commission + f.Tax + f.Transfer + f.Exchange + f.Other }

// Add returns the item-wise sum.
func (f FeeItems) Add(o FeeItems) FeeItems {
	if f.Currency == "" {
		f.Currency = o.Currency
	}
	f.Commission += o.Commission
	f.Tax += o.Tax
	f.Transfer += o.Transfer
	f.Exchange += o.Exchange
	f.Other += o.Other
	return f
}

// Scale returns the items multiplied by rate (splitting an order).
func (f FeeItems) Scale(rate float64) FeeItems {
	f.Commission *= rate
	f.Tax *= rate
	f.Transfer *= rate
	f.Exchange *= rate
	f.Other *= rate
	return f
}

// LedgerLeg is one fill of the order as the ledger booked it: the open/close flag it carried
// (open, close, close_today, close_yesterday; "" for a fill the ledger netted without a flag), quantity,
// price and fee.
type LedgerLeg struct {
	Enter  bool    `json:"enter,omitempty"`
	Offset string  `json:"offset,omitempty"`
	Qty    float64 `json:"qty"`
	Price  float64 `json:"price"`
	AtMS   int64   `json:"at,omitempty"`
	Fee    float64 `json:"fee,omitempty"`
}

// OrderLedger is how the execution ledger values and booked an order. The order is the strategy-facing
// round-trip record; cash and positions live in the account ledger.
//
// Currency is the settlement currency of Profit and of the fees. Multiplier and Inverse are the valuation
// terms of the instrument's rule set: profit = side x (exit - entry) x quantity x Multiplier, or
// side x quantity x Multiplier x (1/entry - 1/exit) for an inverse contract.
type OrderLedger struct {
	Currency   string  `json:"currency,omitempty"`
	Multiplier float64 `json:"multiplier,omitempty"`
	Inverse    bool    `json:"inverse,omitempty"`
	// Funding is the perpetual funding and overnight swap attributed to the order (positive = received) and
	// Income its dividends and coupons, both in Currency and both part of Profit.
	Funding float64 `json:"funding,omitempty"`
	Income  float64 `json:"income,omitempty"`
	// EnterFees and ExitFees itemise ExOrder.Fee of the two legs.
	EnterFees FeeItems `json:"enter_fees,omitzero"`
	ExitFees  FeeItems `json:"exit_fees,omitzero"`
	// Legs are the fills with their open/close flags.
	Legs []LedgerLeg `json:"legs,omitempty"`
	// FundingAccrMS is the time the backtest's constant-rate funding approximation (bt_funding_apr) has been
	// booked up to; 0 = not yet. Runtime state, not persisted. A part cut from the order inherits it.
	FundingAccrMS int64 `json:"-"`
}

// Clone returns a deep copy.
func (l *OrderLedger) Clone() *OrderLedger {
	if l == nil {
		return nil
	}
	c := *l
	c.Legs = append([]LedgerLeg(nil), l.Legs...)
	return &c
}

// Ledger returns the order's ledger terms, nil when the ledger has not seen the order.
func (i *InOutOrder) Ledger() *OrderLedger {
	if i == nil {
		return nil
	}
	if i.ledger != nil {
		return i.ledger
	}
	i.loadInfo()
	switch v := i.Info[OdInfoLedger].(type) {
	case *OrderLedger:
		i.ledger = v
	case map[string]interface{}:
		// decoded from the stored JSON text
		if raw, err := json.Marshal(v); err == nil {
			l := &OrderLedger{}
			if json.Unmarshal(raw, l) == nil {
				i.ledger = l
				i.Info[OdInfoLedger] = l
			}
		}
	}
	return i.ledger
}

// SetLedger binds the ledger terms to the order.
func (i *InOutOrder) SetLedger(l *OrderLedger) {
	i.loadInfo()
	i.ledger = l
	if l == nil {
		delete(i.Info, OdInfoLedger)
	} else {
		i.Info[OdInfoLedger] = l
	}
	i.DirtyInfo = true
}

// Currency is the settlement currency of the order's profit and fees, "" when unknown.
func (i *InOutOrder) Currency() string {
	if l := i.Ledger(); l != nil {
		return l.Currency
	}
	return ""
}

// GrossProfit values quantity qty of the order from entry to price with the instrument's valuation terms
// (multiplier, inverse), before fees.
func (i *InOutOrder) GrossProfit(entry, price, qty float64) float64 {
	mult, inverse := 1.0, false
	if l := i.Ledger(); l != nil {
		inverse = l.Inverse
		if l.Multiplier > 0 {
			mult = l.Multiplier
		}
	}
	var pnl float64
	if inverse {
		if entry <= 0 || price <= 0 {
			return 0
		}
		pnl = qty * mult * (1/entry - 1/price)
	} else {
		pnl = qty * mult * (price - entry)
	}
	if i.Short {
		pnl = -pnl
	}
	return pnl
}

// Notional is the value of qty at price in the order's settlement currency (quantity x multiplier x price, or
// quantity x multiplier / price for an inverse contract).
func (i *InOutOrder) Notional(price, qty float64) float64 {
	mult, inverse := 1.0, false
	if l := i.Ledger(); l != nil {
		inverse = l.Inverse
		if l.Multiplier > 0 {
			mult = l.Multiplier
		}
	}
	if inverse {
		if price <= 0 {
			return 0
		}
		return qty * mult / price
	}
	return qty * mult * price
}

// Reject returns the typed rejection code of an order the ledger refused, "" otherwise.
func (i *InOutOrder) Reject() string { return i.GetInfoString(OdInfoReject) }

func finite(v float64) float64 {
	if math.IsNaN(v) || math.IsInf(v, 0) {
		return 0
	}
	return v
}
