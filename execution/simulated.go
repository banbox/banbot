package execution

import (
	"context"

	"github.com/banbox/banbot/execution/dnum"
)

// SimulatedVenue is the account's view of a simulated (paper) venue. The account applies ledger events,
// settlements and funding to the venue and to its own store as one step: each *With method runs the venue's
// validation, journals the operation, calls commit for the ledger side inside the venue's mutation boundary
// and applies the venue side only when commit applied it.
type SimulatedVenue interface {
	ExecutionAdapter
	// Simulated returns the venue itself (nil for a nil receiver); wrappers that embed the venue promote it, so the
	// account compares it with the adapter to tell the venue from a wrapper.
	Simulated() SimulatedVenue
	SetCalendars(src CalendarSource)
	AdvanceQuote(ctx context.Context, instrument string, quote VisibleQuote, nowMS int64) ([]string, error)
	ApplyBookEventWith(ctx context.Context, ev BookEvent, commit func(context.Context) (bool, error)) (bool, error)
	ApplyOptionExpiryWith(ctx context.Context, event OptionExpiry, commit func(context.Context) (bool, error)) (bool, error)
	// ApplyTerminalSettlementWith calls prepare with the venue's cash and signed steps of the instrument before the
	// commit, to check them against the ledger.
	ApplyTerminalSettlementWith(ctx context.Context, event TerminalSettlement, prepare func(cash dnum.Dec, steps int64) error, commit func(context.Context) (bool, error)) (bool, error)
	// ApplyFundingWith journals a cash change: commit fills delta and reports whether it applied.
	ApplyFundingWith(ctx context.Context, commit func(ctx context.Context, delta *dnum.Dec) (bool, error)) (bool, error)
}

// simulatedVenue returns the adapter as a simulated venue when it is exactly a bound paper venue (not a wrapper
// around one, and not a nil pointer).
func simulatedVenue(a ExecutionAdapter) (SimulatedVenue, bool) {
	sv, ok := a.(SimulatedVenue)
	if !ok {
		return nil, false
	}
	inner := sv.Simulated()
	if inner == nil || any(inner) != any(a) {
		return nil, false
	}
	return inner, true
}

// boundAdapter is implemented by the adapters of this module to report a nil receiver.
type boundAdapter interface{ Bound() bool }
