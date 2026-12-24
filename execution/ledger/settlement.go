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
	// Fallback marks a quote built from the venue ticker because the depth snapshot failed. It is current enough
	// for protections and exits; new entries treat it as stale market data.
	Fallback bool `json:",omitempty"`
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
