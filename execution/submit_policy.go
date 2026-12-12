package execution

import (
	"errors"
	"fmt"
	"math/rand"
	"sync"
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
const (
	RejectVenueRefused         = "venue_refused"
	RejectVenueInsufficient    = "venue_insufficient_funds"
	RejectVenueMargin          = "venue_insufficient_margin"
	RejectVenueRiskLimit       = "venue_risk_limit"
	RejectVenuePrecision       = "venue_precision"
	RejectVenueReduceOnly      = "venue_reduce_only"
	RejectVenueWouldTrigger    = "venue_would_trigger"
	RejectVenueNotTradable     = "venue_not_tradable"
	RejectVenueAccount         = "venue_account_restricted"
	RejectVenuePositionMode    = "venue_position_mode"
	RejectVenueThrottled       = "venue_throttled"
	RejectVenueUnknownDeadline = "venue_unknown_outcome"
)

var venueRejectCodes = map[string]bool{
	RejectVenueRefused: true, RejectVenueInsufficient: true, RejectVenueMargin: true, RejectVenueRiskLimit: true,
	RejectVenuePrecision: true, RejectVenueReduceOnly: true, RejectVenueWouldTrigger: true, RejectVenueNotTradable: true,
	RejectVenueAccount: true, RejectVenuePositionMode: true, RejectVenueThrottled: true, RejectVenueUnknownDeadline: true,
}

// IsVenueRejection reports whether code is a refusal that came from the venue (or from the submit policy) rather
// than from the ledger's pre-trade checks.
func IsVenueRejection(code string) bool { return venueRejectCodes[code] }

// SubmitClass is a row of the policy table.
type SubmitClass string

const (
	ClassRefused   SubmitClass = "refused"
	ClassThrottled SubmitClass = "throttled"
	ClassUnknown   SubmitClass = "unknown"
	ClassHalted    SubmitClass = "halted"
)

// SubmitPolicyRow documents one class of submission failure.
type SubmitPolicyRow struct {
	Class    SubmitClass
	Cause    string
	Retry    string
	Surfaced string
}

// SubmitPolicyTable is the one table of the submission failure policy.
var SubmitPolicyTable = []SubmitPolicyRow{
	{ClassRefused, "venue refusal with a business reason: insufficient funds/margin, price limit, not tradable, lot or min-notional, no short, T+N, reduce-only, precision, account restriction, position mode",
		"none", "one typed rejection (venue_* code); the pending entry/exit ends"},
	{ClassThrottled, "rate limit or temporary ban answered by the venue (nothing created)",
		"bounded exponential backoff with jitter (attempts and total time capped)", "after exhaustion: venue_throttled rejection, once"},
	{ClassUnknown, "outcome unknown: CodeExecutionUnknown, timeout, network failure after the request was written, 5xx",
		"never resent; reconciled by client order id", "order visible as unknown; typed failure once after the unknown deadline"},
	{ClassHalted, "the per-account order-rate guard tripped",
		"nothing is sent until reset", "ErrOrderRateHalted; visible in the dashboard status"},
}

// ErrOrderRateHalted is returned for every submission of an account whose order-rate guard tripped.
var ErrOrderRateHalted = errors.New("execution: order submission halted by the account order-rate guard")

func haltedRejection() error { return &RejectedError{Code: RejectOrderHalted, Err: ErrOrderRateHalted} }

// SubmitThrottled is the error an adapter returns when the venue answered a submit with a rate limit or a
// temporary ban: nothing was created, so the same request (same client order id) may be sent again later.
type SubmitThrottled struct {
	Cause      error
	RetryAfter time.Duration // the venue's hint, 0 when none
}

func (e *SubmitThrottled) Error() string {
	if e.Cause == nil {
		return "execution: venue throttled the order"
	}
	return "execution: venue throttled the order: " + e.Cause.Error()
}
func (e *SubmitThrottled) Unwrap() error { return e.Cause }

// SubmitGuardConfig bounds the retry of throttled submits and the order rate of one account. Zero fields take
// the defaults of DefaultSubmitGuard; a negative MaxOrders disables the rate guard.
type SubmitGuardConfig struct {
	MaxOrders        int           // orders sent per Window before the account is halted
	Window           time.Duration // sliding window of the rate guard
	ThrottleAttempts int           // sends of one order, the first included
	ThrottleBase     time.Duration // first backoff, doubled per attempt
	ThrottleCap      time.Duration // largest single backoff
	ThrottleTotal    time.Duration // largest total time spent backing off
	// ProtectionRetry is the hold before a stop-loss/take-profit exit the venue refused fires again;
	// ProtectionAttempts bounds how often (the first send included). Other refusals are final.
	ProtectionRetry    time.Duration
	ProtectionAttempts int
}

// DefaultSubmitGuard is the policy of an account that sets nothing: 300 orders per minute, 4 sends of a
// throttled order within 10 s.
var DefaultSubmitGuard = SubmitGuardConfig{MaxOrders: 300, Window: time.Minute, ThrottleAttempts: 4,
	ThrottleBase: 250 * time.Millisecond, ThrottleCap: 4 * time.Second, ThrottleTotal: 10 * time.Second,
	ProtectionRetry: time.Minute, ProtectionAttempts: 3}

func (c SubmitGuardConfig) normalized() SubmitGuardConfig {
	d := DefaultSubmitGuard
	if c.MaxOrders != 0 {
		d.MaxOrders = c.MaxOrders
	}
	if c.Window > 0 {
		d.Window = c.Window
	}
	if c.ThrottleAttempts > 0 {
		d.ThrottleAttempts = c.ThrottleAttempts
	}
	if c.ThrottleBase > 0 {
		d.ThrottleBase = c.ThrottleBase
	}
	if c.ThrottleCap > 0 {
		d.ThrottleCap = c.ThrottleCap
	}
	if c.ThrottleTotal > 0 {
		d.ThrottleTotal = c.ThrottleTotal
	}
	if c.ProtectionRetry > 0 {
		d.ProtectionRetry = c.ProtectionRetry
	}
	if c.ProtectionAttempts > 0 {
		d.ProtectionAttempts = c.ProtectionAttempts
	}
	return d
}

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

// HaltReasonRate is the reason of a halt the order-rate guard set itself.
const HaltReasonRate = "order_rate"

// SubmitGuard is the sliding-window order counter of one account and the state it trips to. It is the last line
// of defence against a loop that sends orders faster than any strategy decision can explain: the account stops
// sending (loudly) instead of spamming the venue.
type SubmitGuard struct {
	cfg  SubmitGuardConfig
	mu   sync.Mutex
	sent []time.Time
	halt OrderHalt
	// OnTrip is called once when the guard trips (outside the lock), before the refusal is returned: the account
	// stores the halted state there (SharedAccount), so the halt outlives the process.
	OnTrip func(OrderHalt)
	rng    *rand.Rand
}

// NewSubmitGuard builds the guard of one account.
func NewSubmitGuard(cfg SubmitGuardConfig) *SubmitGuard {
	return &SubmitGuard{cfg: cfg.normalized(), rng: rand.New(rand.NewSource(time.Now().UnixNano()))}
}

// Config returns the effective (defaulted) configuration.
func (g *SubmitGuard) Config() SubmitGuardConfig {
	if g == nil {
		return DefaultSubmitGuard
	}
	return g.cfg
}

// admit counts one send at now and refuses it when the account is halted or this send trips the guard.
func (g *SubmitGuard) admit(now time.Time) error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	if g.halt.Halted {
		g.mu.Unlock()
		return haltedRejection()
	}
	if g.cfg.MaxOrders < 0 {
		g.mu.Unlock()
		return nil
	}
	cut := now.Add(-g.cfg.Window)
	keep := g.sent[:0]
	for _, t := range g.sent {
		if t.After(cut) {
			keep = append(keep, t)
		}
	}
	g.sent = append(keep, now)
	if len(g.sent) <= g.cfg.MaxOrders {
		g.mu.Unlock()
		return nil
	}
	g.halt = OrderHalt{Halted: true, SinceMS: now.UnixMilli(), Sent: len(g.sent) - 1, Limit: g.cfg.MaxOrders, Window: g.cfg.Window, Reason: HaltReasonRate}
	halt, trip := g.halt, g.OnTrip
	g.mu.Unlock()
	if trip != nil {
		trip(halt)
	}
	return haltedRejection()
}

// State returns the halted state.
func (g *SubmitGuard) State() OrderHalt {
	if g == nil {
		return OrderHalt{}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.halt
}

// Reset clears the halted state and the window (an operator action).
func (g *SubmitGuard) Reset() {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.halt, g.sent = OrderHalt{}, nil
	g.mu.Unlock()
}

// restore installs a halted state read back from the account store (a restart keeps the account halted until an
// explicit reset). The send window is not restored: it only counts recent sends and a halted guard admits none.
func (g *SubmitGuard) restore(halt OrderHalt) {
	if g == nil || !halt.Halted {
		return
	}
	halt.Restored = true
	g.mu.Lock()
	g.halt, g.sent = halt, nil
	g.mu.Unlock()
}

// backoff is the wait before send number attempt+1 (attempt >= 1): exponential from ThrottleBase, capped by
// ThrottleCap, with up to 25% jitter, never shorter than the venue's own hint.
func (g *SubmitGuard) backoff(attempt int, hint time.Duration) time.Duration {
	cfg := DefaultSubmitGuard
	var jitter float64 = 0.5
	if g != nil {
		cfg = g.cfg
		g.mu.Lock()
		jitter = g.rng.Float64()
		g.mu.Unlock()
	}
	d := cfg.ThrottleBase
	for i := 1; i < attempt && d < cfg.ThrottleCap; i++ {
		d *= 2
	}
	d = min(d, cfg.ThrottleCap)
	d += time.Duration(float64(d) * 0.25 * jitter)
	return max(d, hint)
}

// throttleBudget reports whether another send is allowed after sends sends that used up spent of backoff time,
// and the wait before it.
func (g *SubmitGuard) throttleBudget(sends int, spent time.Duration, hint time.Duration) (time.Duration, bool) {
	cfg := g.Config()
	if sends >= cfg.ThrottleAttempts {
		return 0, false
	}
	wait := g.backoff(sends, hint)
	if spent+wait > cfg.ThrottleTotal {
		return 0, false
	}
	return wait, true
}

func (h OrderHalt) String() string {
	return fmt.Sprintf("halted at %d (%s): more than %d orders in %s", h.SinceMS, h.Reason, h.Limit, h.Window)
}

// Refusal classes of the close of the old leg of a contract roll (biz/roll_state.go). A roll close is a
// reduce-only market (or marketable limit) order that the venue may refuse for a reason that goes away with time
// (the contract is locked at a price limit, not tradable right now) or for a reason that never does (there is no
// such position, wrong offset, precision, the account is restricted). The first are retried once per bar of the
// old contract's tradable sessions up to markets.<label>.roll.close_retry_bars; the second end the roll at once
// with a typed event instead of burning the retry budget.
//
//	code                         roll close
//	venue_refused                retry   generic business refusal: price limits are reported this way by many venues
//	venue_not_tradable           retry   market closed / contract not tradable now
//	venue_would_trigger          retry   the price crosses the venue's protection band
//	venue_throttled              retry   the bounded in-order backoff is exhausted; the next bar tries again
//	venue_risk_limit             retry   a venue-side risk gate that can clear (open interest, exposure)
//	venue_reduce_only            fail    no position to reduce / invalid offset: sending it again cannot help
//	venue_precision              fail    the request itself is malformed
//	venue_insufficient_funds     fail    a reduction needs no funds: the account state is wrong
//	venue_insufficient_margin    fail    same
//	venue_account_restricted     fail    needs an operator
//	venue_position_mode          fail    needs an operator
//	venue_unknown_outcome        wait    the order may exist: never resent, reconciled by client order id
//	(any other code)             retry   unclassified refusals are bounded by the same retry budget
var rollCloseFailFast = map[string]bool{
	RejectVenueReduceOnly: true, RejectVenuePrecision: true, RejectVenueInsufficient: true, RejectVenueMargin: true,
	RejectVenueAccount: true, RejectVenuePositionMode: true,
}

// RollCloseRetryable reports whether a venue refusal of the old-leg close of a roll is worth trying again on a
// later bar. An unknown outcome (RejectVenueUnknownDeadline) is not a refusal and is never resent: the roll waits
// for the order's reconciliation.
func RollCloseRetryable(code string) bool {
	return code != RejectVenueUnknownDeadline && !rollCloseFailFast[code]
}
