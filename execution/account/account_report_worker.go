package account

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banbot/internal/lifecycle"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The private report loop is three cooperating objects:
//
//   - freezePolicy decides what a failed step costs: a stop caused by the worker's own shutdown is ignored,
//     everything else freezes the account, reaches the error channel and the lifecycle journal;
//   - reconciler runs funding recovery, working-order refresh, venue reconciliation and pending execution,
//     classifying transient venue read failures through transientOutage (skipped, never frozen);
//   - reportWorker owns the stream, the ticker and the dispatch of one report or tick to those two.

type freezePolicy struct {
	ctx     context.Context
	service *SharedAccount
	borrow  *SharedAccountBorrow
	journal *lifecycle.Journal
}

func (p *freezePolicy) fail(id string, cause error, now int64) {
	// A step interrupted by this worker's own shutdown says nothing about
	// the ledger; do not turn a stop into a persisted freeze.
	if p.ctx.Err() != nil && (errors.Is(cause, context.Canceled) || errors.Is(cause, ErrReleased) || errors.Is(cause, ErrOwnerStopped)) {
		return
	}
	// The cause otherwise only reaches reportErrors, which nobody may read.
	log.Error("account frozen by the private report worker", zap.String("reason", id), zap.Error(cause))
	freezeErr := p.borrow.freezeFailure(id, cause, now)
	select {
	case p.service.reportErrors <- errors.Join(cause, freezeErr):
	default:
	}
	if id == "private-stream-closed" {
		p.journal.Record("disconnect", "failed")
	}
	p.journal.Record("error", "failed")
}

type reconciler struct {
	ctx             context.Context
	service         *SharedAccount
	borrow          *SharedAccountBorrow
	freeze          *freezePolicy
	outage          *TransientOutage
	timing          ExecutionTiming
	lastFundingMS   int64
	lastReconcileMS int64
}

// recoverCash fetches funding settlements. It is not run on every tick:
// a reconciliation cash mismatch fetches on demand (settleAndReconcile),
// and fundingRecoveryInterval keeps the watermark advancing. Polling it
// every tick exceeded the venue's income rate limit within minutes.
func (r *reconciler) recoverCash() error {
	recovery, ok := r.service.Opts.Adapter.(interface {
		RecoverCash(context.Context, *SharedAccountBorrow) error
	})
	if !ok {
		return nil
	}
	if err := recovery.RecoverCash(r.ctx, r.borrow); err != nil {
		return err
	}
	r.lastFundingMS = r.timing.Clock.NowMS()
	return nil
}

// settleAndReconcile returns (skipped, err). skipped means a transient
// venue read failed: the account stays unready until a later attempt
// succeeds, nothing is frozen and the worker keeps running.
func (r *reconciler) settleAndReconcile(id string) (bool, error) {
	if r.timing.Clock.NowMS()-r.lastFundingMS >= fundingRecoveryInterval.Milliseconds() {
		if err := r.recoverCash(); err != nil {
			if !TransientAccountReadError(err) {
				return false, err
			}
			// Back off instead of hitting a rate-limited endpoint every tick.
			// Reconcile still decides: without a new settlement it succeeds.
			r.lastFundingMS = r.timing.Clock.NowMS() - fundingRecoveryInterval.Milliseconds() + fundingRetryBackoff.Milliseconds()
			r.outage.NoteRateLimit(id+"-funding", err)
			log.Warn("scheduled funding fetch failed transiently; retrying later", zap.String("stage", id), zap.Error(err))
		}
	}
	now := r.timing.Clock.NowMS()
	err := r.borrow.Reconcile(fmt.Sprintf("%s/%d", id, now), now)
	if errors.Is(err, store.ErrReconciliationCashMismatch) {
		// A settlement since the last fetch explains the difference.
		// A genuine external change still mismatches after the fetch.
		if ferr := r.recoverCash(); ferr != nil {
			if r.outage.transient(id+"-funding", ferr) {
				return true, nil
			}
			return false, ferr
		}
		if ferr := r.service.executorFor(r.ctx).CompleteFees(); ferr != nil {
			log.Warn("execution: order fees are not complete yet", zap.Error(ferr))
		}
		now = r.timing.Clock.NowMS()
		err = r.borrow.Reconcile(fmt.Sprintf("%s/%d", id, now), now)
		// a fee still to be read from the fills explains a difference for a while: the account stays unready
		// and is reconciled again, instead of freezing
		if completer, ok := r.service.Opts.Adapter.(FeeCompleter); ok && errors.Is(err, store.ErrReconciliationCashMismatch) && completer.FeesOutstanding(r.ctx) {
			log.Warn("execution: cash differs while order fees are outstanding", zap.String("stage", id), zap.Error(err))
			return true, nil
		}
	}
	if err != nil && r.outage.transient(id, err) {
		return true, nil
	}
	return false, err
}

// reconcile reports whether the worker keeps running (false: a failure froze the account).
func (r *reconciler) reconcile(reason string) bool {
	endCycle := r.service.beginReconcileCycle()
	defer endCycle()
	if err := r.borrow.RefreshWorkingOrders(r.ctx, r.timing.Clock.NowMS()); err != nil {
		if r.outage.transient(reason+"-recovery", err) {
			return true
		}
		r.freeze.fail(reason+"-recovery", err, r.timing.Clock.NowMS())
		return false
	}
	skipped, err := r.settleAndReconcile(reason + "-reconcile")
	// A resting order that filled or was cancelled between the refresh
	// above and the venue snapshot disagrees once; refresh again so the
	// fill is processed before any freeze. Persistent disagreement still
	// freezes after the bounded retries.
	for attempt := 1; attempt < ReconcileRaceAttempts && err != nil && reconcileRaceError(err); attempt++ {
		select {
		case <-r.ctx.Done():
			attempt = ReconcileRaceAttempts
			continue
		case <-time.After(r.timing.ReconcileRacePause):
		}
		if rerr := r.borrow.RefreshWorkingOrders(r.ctx, r.timing.Clock.NowMS()); rerr != nil {
			if r.outage.transient(reason+"-recovery", rerr) {
				return true
			}
			r.freeze.fail(reason+"-recovery", rerr, r.timing.Clock.NowMS())
			return false
		}
		skipped, err = r.settleAndReconcile(reason + "-reconcile")
	}
	if err != nil {
		r.freeze.fail(reason+"-reconcile", err, r.timing.Clock.NowMS())
		return false
	}
	if skipped {
		return true
	}
	r.lastReconcileMS = r.timing.Clock.NowMS()
	r.outage.recovered()
	if err := r.borrow.AdvancePendingExecution(r.ctx, r.timing.Clock.NowMS()); err != nil {
		if r.outage.transient(reason+"-pending-execution", err) {
			return true
		}
		r.freeze.fail(reason+"-pending-execution", err, r.timing.Clock.NowMS())
		return false
	}
	// Keeps the loss-stop equity history current while no robot asks.
	// It is advisory sampling: a failure must not freeze the account.
	_, _ = r.borrow.LossStopStatus(r.ctx, r.timing.Clock.NowMS())
	endCycle() // listeners run outside the cycle: they may send commands
	r.service.NotifyCommitted()
	return true
}

// advanceOnly is the cheap periodic step of a reconciled account: pending execution on visible quotes.
// handled is false when the account is not reconciled and a full reconciliation is due; stop is true when a
// failure froze the account.
func (r *reconciler) advanceOnly() (handled, stop bool) {
	reconciled, held := false, false
	err := r.borrow.WithState(func(s *SharedAccount) error {
		if reconciled = s.Reconciled(); !reconciled {
			held = s.stickyHeld.Load()
			return nil
		}
		return s.AdvancePendingExecution(r.ctx, r.timing.Clock.NowMS())
	})
	if reconciled && (err == nil || r.outage.transient("private-periodic-pending-execution", err)) {
		return true, false
	}
	if reconciled {
		r.freeze.fail("private-periodic-pending-execution", err, r.timing.Clock.NowMS())
		return true, true
	}
	// A sticky freeze outlasts reconciliations: keep their normal interval instead of retrying on every tick.
	return held, false
}

// afterOrderReport reconciles after a recovered order and advances pending execution.
func (r *reconciler) afterOrderReport(orderID string, now int64) {
	// A transient read failure leaves the account unready; the next periodic tick reconciles again.
	// The recovered fill is committed either way: listeners are notified by the caller even when
	// reconciliation was skipped.
	skipped, err := r.settleAndReconcile("private-reconcile/" + orderID)
	if err != nil && !r.outage.transient("private-reconcile/"+orderID, err) {
		r.freeze.fail("private-reconcile-error/"+orderID, err, now)
		return
	}
	if skipped {
		return
	}
	r.lastReconcileMS = r.timing.Clock.NowMS()
	r.outage.recovered()
	if err := r.borrow.AdvancePendingExecution(r.ctx, r.timing.Clock.NowMS()); err != nil && !r.outage.transient("private-pending-execution/"+orderID, err) {
		r.freeze.fail("private-pending-execution/"+orderID, err, r.timing.Clock.NowMS())
	}
}

type reportWorker struct {
	ctx     context.Context
	cancel  context.CancelFunc
	service *SharedAccount
	borrow  *SharedAccountBorrow
	stream  <-chan BanexgStreamReport
	tick    time.Duration
	timing  ExecutionTiming
	outage  *TransientOutage
	freeze  *freezePolicy
	recon   *reconciler
}

func newReportWorker(ctx context.Context, cancel context.CancelFunc, service *SharedAccount, borrow *SharedAccountBorrow, stream <-chan BanexgStreamReport, journal *lifecycle.Journal) *reportWorker {
	timing := service.Opts.Timing.WithDefaults()
	outage := &TransientOutage{journal: journal, clock: timing.Clock}
	freeze := &freezePolicy{ctx: ctx, service: service, borrow: borrow, journal: journal}
	return &reportWorker{ctx: ctx, cancel: cancel, service: service, borrow: borrow, stream: stream, tick: timing.ReportTick, timing: timing, outage: outage, freeze: freeze,
		recon: &reconciler{ctx: ctx, service: service, borrow: borrow, freeze: freeze, outage: outage, timing: timing}}
}

// stop ends the worker after a freeze: cancel the stream and join its translation work.
func (w *reportWorker) stop() {
	w.cancel()
	w.service.joinReportSource(w.stream)
}

func (w *reportWorker) run() {
	ticker := time.NewTicker(w.tick)
	defer ticker.Stop()
	for {
		select {
		case <-w.ctx.Done():
			// The source closes its channel after its accepted translation work
			// joins. Discard queued hints after stop, before closing the store.
			w.service.joinReportSource(w.stream)
			return
		case <-ticker.C:
			if !w.onTick() {
				return
			}
		case report, ok := <-w.stream:
			if !ok {
				if w.ctx.Err() == nil {
					w.freeze.fail("private-stream-closed", errors.New("execution: private account stream closed"), w.timing.Clock.NowMS())
				}
				return
			}
			if !w.onReport(report) {
				return
			}
		}
	}
}

// onTick returns false when the worker must end.
func (w *reportWorker) onTick() bool {
	w.enforceLease()
	if w.outage.Paused() {
		return true
	}
	if err := w.service.executorFor(w.ctx).CompleteFees(); err != nil {
		// the orders are booked; only their fee is still to come
		log.Warn("execution: order fees are not complete yet", zap.Error(err))
	}
	// A full venue snapshot costs request weight shared by every
	// process on the host IP. The private stream wakes reconciliation
	// on account changes; between periodic snapshots a reconciled
	// account only advances pending execution on visible quotes.
	if w.outage.sinceMS == 0 && w.timing.Clock.NowMS()-w.recon.lastReconcileMS < w.timing.ReconcileInterval.Milliseconds() {
		handled, stop := w.recon.advanceOnly()
		if stop {
			w.stop()
			return false
		}
		if handled {
			return true
		}
	}
	if !w.recon.reconcile("private-periodic") {
		w.stop()
		return false
	}
	return true
}

// onReport handles one private report and returns false when the worker must end.
func (w *reportWorker) onReport(report BanexgStreamReport) bool {
	now := w.timing.Clock.NowMS()
	switch {
	case report.ExternalOrder != nil:
		w.onExternalReport(report, now)
	case report.AccountChanged && report.Err == nil && report.UnassignedExchangeID == "" && report.OrderID == "":
		// A wake-up only: the first periodic tick after a rate-limit
		// pause reconciles the same change.
		if w.outage.Paused() {
			return true
		}
		if !w.recon.reconcile("private-account") {
			w.stop()
			return false
		}
	case report.Err != nil || report.UnassignedExchangeID != "" || report.OrderID == "":
		w.freeze.fail("private-report/"+report.UnassignedExchangeID, errors.Join(report.Err, errors.New("execution: unassigned private account report")), now)
	default:
		w.onOrderReport(report, now)
	}
	w.service.NotifyCommitted()
	return true
}

// onExternalReport recovers an order placed outside the robot and reconciles, as one reconciliation cycle.
func (w *reportWorker) onExternalReport(report BanexgStreamReport, now int64) {
	defer w.service.beginReconcileCycle()()
	id := report.UnassignedExchangeID
	// A transient read failure leaves the report to the next periodic reconciliation, which freezes the account if
	// the venue holds something the ledger cannot explain.
	if err := w.borrow.RecoverExternalReport(w.ctx, report); err != nil {
		if !w.outage.transient("private-external/"+id, err) {
			w.freeze.fail("private-external/"+id, err, now)
		}
	} else if err := w.borrow.Reconcile(fmt.Sprintf("private-external-reconcile/%s/%d", id, now), now); err != nil {
		if !w.outage.transient("private-external-reconcile/"+id, err) {
			w.freeze.fail("private-external-reconcile/"+id, err, now)
		}
	} else if err := w.borrow.AdvancePendingExecution(w.ctx, w.timing.Clock.NowMS()); err != nil && !w.outage.transient("private-external-pending/"+id, err) {
		w.freeze.fail("private-external-pending/"+id, err, w.timing.Clock.NowMS())
	}
}

// onOrderReport recovers a reported order and reconciles, as one reconciliation cycle: the recovery leaves the
// account unready until the reconciliation that follows it.
func (w *reportWorker) onOrderReport(report BanexgStreamReport, now int64) {
	defer w.service.beginReconcileCycle()()
	if err := w.borrow.Recover(report.OrderID); err != nil {
		// A transient read leaves the account unready; the next periodic cycle reads the working order again.
		if !w.outage.transient("private-recovery/"+report.OrderID, err) {
			w.freeze.fail("private-recovery/"+report.OrderID, err, now)
		}
		return
	}
	w.recon.afterOrderReport(report.OrderID, now)
}
