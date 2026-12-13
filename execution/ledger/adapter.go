package ledger

import (
	"context"
)

type AdapterCapabilities struct {
	PostOnly              bool
	QueryClientID         bool
	AuthoritativeNotFound bool
	StableTradeID         bool
	CumulativeReports     bool
}

type SubmitReceipt struct {
	ExchangeID string
	Rejected   bool
	// Reason is the venue refusal code (Reject* venue codes) of a Rejected receipt; empty when the adapter gives none.
	Reason string
	Fills  []FillReport
}

type QueryResult struct {
	Found         bool
	Authoritative bool
	Complete      bool // quantity/cost/fee and fills are complete, including a confirmed zero-fill order
	Receipt       SubmitReceipt
	Canceled      bool
}

// VenuePosition is a venue's report of one instrument: each direction with today's quantity where the
// venue distinguishes it.
type VenuePosition struct {
	Long, Short *VenueSide `json:",omitempty"`
}

type VenueSnapshot struct {
	Cash      string
	Positions map[string]int64 // net signed steps per instrument
	// Buckets is the per-side detail behind Positions (two-sided positions, today's quantity). Optional.
	Buckets    map[string]VenuePosition `json:",omitempty"`
	OpenOrders []QueryResult
	Fills      []FillReport
}

// ExecutionAdapter returns reports instead of invoking synchronous callbacks
// into OwnerExecutor. Implementations must respect context cancellation and a
// bounded transport timeout. They may not invent authoritative absence from a
// transient error. No exchange-specific logic belongs in this package.
type ExecutionAdapter interface {
	Capabilities() AdapterCapabilities
	Submit(context.Context, OrderIntent, string) (SubmitReceipt, error)
	Cancel(context.Context, string) (bool, error)
	Query(context.Context, string, string) (QueryResult, error)
	Snapshot(context.Context) (VenueSnapshot, error)
}
