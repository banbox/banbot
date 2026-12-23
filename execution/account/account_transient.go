package account

import (
	"context"
	"errors"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// ErrAccountQuoteNotVisible: the account market stream has no fresh depth for
// an instrument yet (just after registration) or it went stale. Pending
// execution cannot evaluate that instrument this tick; it is retried, never a
// reason to freeze the account.
var ErrAccountQuoteNotVisible = errors.New("execution: account depth not yet visible or stale")

// fundingRecoveryInterval bounds how long the funding watermark may lag while
// no reconciliation mismatch asks for a fetch. Venues settle funding every one
// to eight hours; the income endpoint is heavily rate limited.
const fundingRecoveryInterval = 5 * time.Minute

// fundingRetryBackoff delays the next scheduled funding fetch after a
// transient failure (an on-demand fetch after a cash mismatch is not delayed).
const fundingRetryBackoff = 30 * time.Second

// ExecutionTiming is the cadence of the private report worker of one SharedAccount (SharedExecutionOptions.Timing).
// A zero field takes its default; tests inject short values instead of rewriting package state.
type ExecutionTiming struct {
	// ReportTick is the worker's tick period (default 5s).
	ReportTick time.Duration
	// ReconcileInterval spaces the periodic full venue snapshots (balance, positions, all open and
	// conditional orders; default 30s). Account-change wake-ups, order reports and transient outages
	// reconcile sooner; ticks in between only advance pending execution.
	ReconcileInterval time.Duration
	// ReconcileRacePause separates the bounded refresh+reconcile retries when venue state moved between
	// the two steps (default 500ms).
	ReconcileRacePause time.Duration
	// ReportJoinTimeout bounds how long a stopping worker waits for the private report source to close
	// (default 15s).
	ReportJoinTimeout time.Duration
	// OperationTimeout bounds the private report stream setup when the caller sets no deadline
	// (default 15s).
	OperationTimeout time.Duration
	// Clock is the time source of the worker's reconcile cadence, freeze stamps and outage tracking
	// (default: the wall clock). A simulated run injects its simulated clock.
	Clock Clock
}

// LedgerDiffersFromVenue reports a reconciliation refused because positions, cash or ownership differ from the
// venue: an operator decision (restore the venue, or align the ledger), not a broken session.
func LedgerDiffersFromVenue(err error) bool {
	return errors.Is(err, store.ErrReconciliationPositionMismatch) || errors.Is(err, store.ErrReconciliationCashMismatch) ||
		errors.Is(err, store.ErrReconciliationUnassigned)
}

func (t ExecutionTiming) WithDefaults() ExecutionTiming {
	if t.ReportTick <= 0 {
		t.ReportTick = 5 * time.Second
	}
	if t.ReconcileInterval <= 0 {
		t.ReconcileInterval = 30 * time.Second
	}
	if t.ReconcileRacePause <= 0 {
		t.ReconcileRacePause = 500 * time.Millisecond
	}
	if t.ReportJoinTimeout <= 0 {
		t.ReportJoinTimeout = privateReportJoinTimeout
	}
	if t.OperationTimeout <= 0 {
		t.OperationTimeout = defaultOperationTimeout
	}
	if t.Clock == nil {
		t.Clock = WallClock
	}
	return t
}

// rateLimitDefaultPause is used when a rate-limit error carries no Retry-After.
const RateLimitDefaultPause = 30 * time.Second

// transientOutageAlarm is how long a transient read failure may persist before
// it is logged as an error (it keeps the account unready meanwhile).
const transientOutageAlarm = time.Minute

// transientAccountReadError reports venue read failures expected to clear by
// themselves: network failures, timeouts, rate limits, temporary bans, venue
// overload and indeterminate read results. The private report worker skips the
// tick for these instead of freezing the account and stopping: the account
// stays unready (new entries are refused with RejectAccountNotReady) until a
// later reconciliation succeeds. Any other error keeps the fail-closed freeze.
func TransientAccountReadError(err error) bool {
	if err == nil {
		return false
	}
	// An unusable quote says nothing about the ledger, so it is checked first: a tick joins it with the
	// cancellation of the market feed when the process stops before the report worker does.
	if errors.Is(err, ErrAccountQuoteNotVisible) {
		return true
	}
	var expired *ledger.QuoteExpiredError
	if errors.As(err, &expired) { // a quote that expired while the tick was preparing: the next tick reads a fresh one
		return true
	}
	if errors.Is(err, context.Canceled) {
		return false
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var e *errs.Error
	if errors.As(err, &e) && e != nil {
		switch e.Code {
		case errs.CodeNetFail, errs.CodeTimeout, errs.CodeSystemBusy, errs.CodeServerError,
			errs.CodeRateLimit, errs.CodeTemporarilyBanned, errs.CodeExecutionUnknown:
			return true
		}
	}
	return false
}

// TransientVenueReadError is transientAccountReadError for callers outside the
// account owner (for example live data sources polling venue endpoints).
func TransientVenueReadError(err error) bool { return TransientAccountReadError(err) }

// transientOutage tracks one continuous run of transient read failures of the
// report worker for logging. It is used by the worker goroutine only.
type TransientOutage struct {
	journal *lifecycle.Journal
	clock   Clock
	sinceMS int64
	alarmed bool
	// pauseUntilMS honours a venue rate limit: polling inside the venue's
	// Retry-After window can escalate a 429 into an IP ban.
	PauseUntilMS int64 `json:"-"`
}

// rateLimitPause is the back-off a rate-limit error asks for: the venue's
// Retry-After when banexg carries it, else rateLimitDefaultPause.
func RateLimitPause(err error) time.Duration {
	var e *errs.Error
	if !errors.As(err, &e) || e == nil || e.Code != errs.CodeRateLimit && e.Code != errs.CodeTemporarilyBanned {
		return 0
	}
	if seconds, ok := e.Data.(int64); ok && seconds > 0 {
		return time.Duration(seconds) * time.Second
	}
	return RateLimitDefaultPause
}

// noteRateLimit extends the polling pause when err is a venue rate limit.
func (o *TransientOutage) NoteRateLimit(stage string, err error) {
	now := o.clock.NowMS()
	if pause := RateLimitPause(err); pause > 0 && now+pause.Milliseconds() > o.PauseUntilMS {
		o.PauseUntilMS = now + pause.Milliseconds()
		log.Warn("venue rate limit; pausing account polling", zap.String("stage", stage), zap.Duration("pause", pause))
	}
}

// paused reports whether periodic venue polling must wait for a rate limit.
func (o *TransientOutage) Paused() bool { return o.clock.NowMS() < o.PauseUntilMS }

// transient classifies err and logs the start of an outage (warn) and its
// persistence beyond transientOutageAlarm (error, once).
func (o *TransientOutage) transient(stage string, err error) bool {
	if !TransientAccountReadError(err) {
		return false
	}
	o.NoteRateLimit(stage, err)
	now := o.clock.NowMS()
	if o.sinceMS == 0 {
		o.sinceMS = now
		log.Warn("account venue read failed transiently; account unready, retrying", zap.String("stage", stage), zap.Error(err))
		o.journal.Record("disconnect", "failed")
	} else if !o.alarmed && now-o.sinceMS >= transientOutageAlarm.Milliseconds() {
		o.alarmed = true
		log.Error("account venue reads keep failing; new entries are refused until they recover", zap.String("stage", stage), zap.Duration("for", time.Duration(now-o.sinceMS)*time.Millisecond), zap.Error(err))
	}
	return true
}

func (o *TransientOutage) recovered() {
	if o.sinceMS != 0 {
		log.Info("account venue reads recovered", zap.Duration("after", time.Duration(o.clock.NowMS()-o.sinceMS)*time.Millisecond))
		o.journal.Record("recovery", "ok")
	}
	*o = TransientOutage{journal: o.journal, clock: o.clock}
}
