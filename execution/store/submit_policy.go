package store

import (
	"fmt"
	"time"
)

// Order-submission failure policy of the live path. ONE table (SubmitPolicyTable) says what happens to a submit
// that did not produce an acknowledged order; the code below implements exactly those rows and the docs
// (doc/project/06_execution.md, bandoc live_trading) repeat the same table.
//
//	class      what the adapter reports                       automatic retry                      surfaced to the strategy
//	refused    SubmitReceipt{Rejected, Reason}: the venue     none, ever                           one typed rejection (EvtOrderRejected,
//	           answered about THIS request and created                                             reason = venue_* code), the pending
//	           nothing (insufficient funds/margin, price                                           entry/exit ends
//	           limit, not tradable, lot/min-notional,
//	           no short, T+N, reduce-only, precision,
//	           account restriction, position mode)
//	throttled  *SubmitThrottled: rate limit / temporary ban   bounded exponential backoff with      after the attempts or the total time are
//	           answered by the venue (nothing was created)    jitter: SubmitGuardConfig.Throttle*  used up: the order ends Rejected with
//	                                                                                                venue_throttled, one typed rejection
//	unknown    any other error (CodeExecutionUnknown,         never resent. The order is Unknown,  the order is visible as pending/unknown;
//	           timeout, network after the write, 5xx)         blocks ordinary submission and is    past the unknown deadline a typed failure
//	                                                          reconciled by client order id        is delivered once (the order stays Unknown)
//	halted     the per-account order-rate guard tripped       none: nothing is sent until an       the order is refused with
//	                                                          explicit ResetOrderHalt (the state   ErrOrderRateHalted
//	                                                          is stored: a restart stays halted)
//
// A pending entry or exit whose order ended Rejected (refused or exhausted throttling) is terminated by the
// owner in the same step (endRefusedPending) and a StrategyAcceptedEvent{Rejected: code} is committed, so the
// autonomous tick does not plan it again: a refusal is never retried by the tick cadence.

// Venue refusal codes: the closed set of reasons a venue answer maps to (banexg's unified error codes, mapped
// by the adapter). They are rejection codes like the ledger's own (IsRejectionCode).

const RejectVenueRefused = "venue_refused"

// OrderHalt is the visible halted state of an account's order-rate guard.
type OrderHalt struct {
	Halted  bool
	SinceMS int64
	Sent    int // orders sent inside the window when it tripped
	Limit   int
	Window  time.Duration
	// Reason says why the account is halted (HaltReasonRate for the order-rate guard).
	Reason string
	// Restored marks a halt read back from the account store at start: the process that tripped it is gone.
	Restored bool
}

func (h OrderHalt) String() string {
	return fmt.Sprintf("halted at %d (%s): more than %d orders in %s", h.SinceMS, h.Reason, h.Limit, h.Window)
}
