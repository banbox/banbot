package script

import "context"

// Names shared by the script API, its hosts and the signal runner.

// Intent actions.
const (
	ActionEnter   = "enter"
	ActionExit    = "exit"
	ActionSetStop = "set_stop" // move the stop of one order; hosts apply it only when it tightens
)

// Entry functions of the signal slot; a script defines at least one of them.
const (
	EntryOnBar   = "onBar"
	EntryOnTick  = "onTick"
	EntryOnOrder = "onOrder"
)

// MarketQuery selects one instrument; empty exchange and market mean those of the host.
type MarketQuery struct {
	Exchange string `json:"exchange,omitempty"`
	Market   string `json:"market,omitempty"`
	Symbol   string `json:"symbol"`
}

// Ticker is the latest public quote of an instrument.
type Ticker struct {
	Last float64 `json:"last"`
	Bid  float64 `json:"bid"`
	Ask  float64 `json:"ask"`
	TS   int64   `json:"ts"`
}

// Funding is the current funding rate of a perpetual contract.
type Funding struct {
	Rate          float64 `json:"rate"`
	NextFundingMS int64   `json:"nextFundingMs"`
}

// MarketReader serves ctx.data.ticker and ctx.data.funding (capability data.read).
type MarketReader interface {
	Ticker(ctx context.Context, q MarketQuery) (Ticker, error)
	// Funding returns nil without an error for instruments that have no funding.
	Funding(ctx context.Context, q MarketQuery) (*Funding, error)
}
