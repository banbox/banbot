package account

import (
	"context"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/startfail"
)

// SimulatedVenue is the account's view of a simulated (paper) venue. The account applies ledger events,
// settlements and funding to the venue and to its own store as one step: each *With method runs the venue's
// validation, journals the operation, calls commit for the ledger side inside the venue's mutation boundary
// and applies the venue side only when commit applied it.
type SimulatedVenue interface {
	ledger.ExecutionAdapter
	// Simulated returns the venue itself (nil for a nil receiver); wrappers that embed the venue promote it, so the
	// account compares it with the adapter to tell the venue from a wrapper.
	Simulated() SimulatedVenue
	SetCalendars(src ledger.CalendarSource)
	AdvanceQuote(ctx context.Context, instrument string, quote ledger.VisibleQuote, nowMS int64) ([]string, error)
	ApplyBookEventWith(ctx context.Context, ev ledger.BookEvent, commit func(context.Context) (bool, error)) (bool, error)
	ApplyOptionExpiryWith(ctx context.Context, event store.OptionExpiry, commit func(context.Context) (bool, error)) (bool, error)
	// ApplyTerminalSettlementWith calls prepare with the venue's cash and signed steps of the instrument before the
	// commit, to check them against the ledger.
	ApplyTerminalSettlementWith(ctx context.Context, event store.TerminalSettlement, prepare func(cash dnum.Dec, steps int64) error, commit func(context.Context) (bool, error)) (bool, error)
	// ApplyFundingWith journals a cash change: commit fills delta and reports whether it applied.
	ApplyFundingWith(ctx context.Context, commit func(ctx context.Context, delta *dnum.Dec) (bool, error)) (bool, error)
	// AmendWith journals an account registration amendment of the venue (cash deposited or withdrawn, new costs)
	// under the venue lock; commit runs in the same transaction with the venue cash after the change and posts the
	// ledger side. A cost change needs a venue without positions and open orders (ErrPaperNotFlat).
	AmendWith(ctx context.Context, change PaperAmendment, commit func(ctx context.Context, venueCash dnum.Dec) error) error
	// SetMarketState tells the venue the price band, status and session its fills of an instrument are guarded by.
	SetMarketState(ctx context.Context, instrument string, state ledger.MarketState) error
}

// asSimulated returns the adapter as a simulated venue when it is exactly a bound paper venue (not a wrapper
// around one, and not a nil pointer).
func AsSimulated(a ledger.ExecutionAdapter) (SimulatedVenue, bool) {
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

// PaperAmendment is what a registration amendment changes in the simulated venue: cash it gains or loses (the
// declared paper cash moved) and its new fee and slippage rates (nil = unchanged).
type PaperAmendment struct {
	CashDelta dnum.Dec  `json:",omitempty"`
	Fee       *dnum.Dec `json:",omitempty"`
	Slippage  *dnum.Dec `json:",omitempty"`
}

// ErrPaperNotFlat: the simulated venue holds a position or an open order, so its costs cannot change.
var ErrPaperNotFlat = startfail.Sentinel("paper_not_flat", "execution: the simulated venue is not flat")
