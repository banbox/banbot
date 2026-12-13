package ledger

import (
	"github.com/banbox/banbot/execution/dnum"
)

type VisibleQuote struct {
	Bid          dnum.Dec
	Ask          dnum.Dec
	AtMS         int64
	ReceivedMS   int64
	ValidUntilMS int64
	Bar          int64
}

type InternalMatch struct {
	ID         string
	PlanID     string
	Instrument Instrument
	BuyIntent  VirtualIntentID
	SellIntent VirtualIntentID
	Steps      int64
	Quote      VisibleQuote
	AtMS       int64
}
