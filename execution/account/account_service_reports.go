package account

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"

	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/internal/lifecycle"
)

const privateReportJoinTimeout = 15 * time.Second

// reconcileRaceAttempts bounds refresh+reconcile runs per tick when the venue
// state moved between the two steps; reconcileRacePause separates them.
const ReconcileRaceAttempts = 3

// reconcileRaceError excludes the cash mismatch, which settleAndReconcile
// already retries after an on-demand funding fetch.
func reconcileRaceError(err error) bool {
	return errors.Is(err, ErrReconciliationOrderAbsent) || errors.Is(err, store.ErrReconciliationPositionMismatch)
}

// Serialize checkpoint capture and commit under the service's exclusive store
// lease. Each committed failure advances the durable checkpoint; a later
// service lifecycle therefore cannot reuse an earlier immutable event ID.
// Close joins each drain once and retains its result, including failed commits.
func (s *SharedAccount) FreezeFailure(ctx context.Context, reason string, now int64) error {
	return s.freezeFailure(ctx, reason, nil, now)
}

// freezeFailure is FreezeFailure keeping the cause for the operator (Store.LoadRiskFreeze).
func (s *SharedAccount) freezeFailure(ctx context.Context, reason string, cause error, now int64) error {
	s.failureFreezeMu.Lock()
	defer s.failureFreezeMu.Unlock()
	snapshot, err := s.AccountStore.Snapshot(ctx)
	if err != nil {
		return err
	}
	event := ledger.CashEvent{ID: fmt.Sprintf("%s/%d", reason, snapshot.Checkpoint), Kind: ledger.ExternalCashChange, Postings: []ledger.CashPosting{{Amount: dnum.Zero}}, AtMS: now, Detail: FailureText(cause)}
	_, err = s.AccountStore.ApplyCashEvent(ctx, event)
	return err
}

// The source must close its report channel after cancellation and join its
// transport in Adapter.Close. A broken source cannot hold the core Join forever.
func (s *SharedAccount) reportShutdownFailure(cause error) {
	// Process.Close has already stopped owner admission. The service still owns
	// the open store and joins this worker before Store.Close, so commit only the
	// idempotent risk freeze directly; never resume exchange work after stop.
	freezeErr := s.FreezeFailure(detachedPersist(s.Ctx), "private-stream-shutdown", s.Opts.Timing.Clock.NowMS())
	err := errors.Join(cause, freezeErr)
	s.Mu.Lock()
	s.Ready = false
	s.ReportShutdownErr = errors.Join(s.ReportShutdownErr, err)
	s.Mu.Unlock()
	select {
	case s.reportErrors <- err:
	default:
	}
}

var errReportHintsQueued = errors.New("private recovery hints remain unsettled after cancellation")

// onlyQueuedHints reports that a stopped report source was joined and nothing but discarded hints went wrong. A
// hint only names something to look up, so a later successful reconciliation covers it.
func onlyQueuedHints(err error) bool {
	if joined, ok := err.(interface{ Unwrap() []error }); ok {
		for _, part := range joined.Unwrap() {
			if !onlyQueuedHints(part) {
				return false
			}
		}
		return true
	}
	return errors.Is(err, errReportHintsQueued)
}

func drainReportSource(stream <-chan BanexgStreamReport, limit time.Duration) error {
	timer := time.NewTimer(limit)
	defer timer.Stop()
	queued := 0
	for {
		select {
		case _, ok := <-stream:
			if !ok {
				if queued > 0 {
					return fmt.Errorf("execution: %d %w; durable orders require startup recovery", queued, errReportHintsQueued)
				}
				return nil
			}
			queued++
		case <-timer.C:
			return errors.Join(context.DeadlineExceeded, fmt.Errorf("execution: private report source did not close after cancellation; %d recovery hints require startup recovery", queued))
		}
	}
}

func (s *SharedAccount) joinReportSource(stream <-chan BanexgStreamReport) {
	if err := drainReportSource(stream, s.Opts.Timing.WithDefaults().ReportJoinTimeout); err != nil {
		s.reportShutdownFailure(err)
	}
}

// StartReports starts exactly one process-owned private account stream. The
// adapter stream provides identity wake-ups; only authoritative recovery queries
// mutate fills. Stream failure/unknown identity persists a risk freeze.
func (b *SharedAccountBorrow) StartReports() error {
	return b.StartReportsContext(b.Ctx)
}

// Startup cancellation applies only until registration completes. The accepted
// stream then belongs to the account service, independently of its borrower.
func (b *SharedAccountBorrow) StartReportsContext(callerCtx context.Context) error {
	return b.StartObservedReports(callerCtx, nil)
}

// StartObservedReports starts the private report worker once: check the state of a previous start, open the
// stream under the owner, then hand it to the worker goroutine (account_report_worker.go).
func (b *SharedAccountBorrow) StartObservedReports(callerCtx context.Context, journal *lifecycle.Journal) error {
	return b.Use(func(s *SharedAccount) error {
		if running, err := s.reportWorkerStarted(); running || err != nil {
			return err
		}
		stream, err := s.openReportStream(b, callerCtx)
		if err != nil {
			return err
		}
		s.launchReportWorker(stream, journal)
		return nil
	})
}

// reportWorkerStarted reports a worker that already runs; a worker that stopped leaves the account unready.
func (s *SharedAccount) reportWorkerStarted() (bool, error) {
	if s.ReportDone == nil {
		return false, nil
	}
	select {
	case <-s.ReportDone:
		s.Ready = false
		return true, errors.New("execution: private account report worker stopped; recovery and a new account session are required")
	default:
		return true, nil
	}
}

// openedReports is an accepted private stream with the context and cancel that own it.
type openedReports struct {
	ctx    context.Context
	cancel context.CancelFunc
	stream <-chan BanexgStreamReport
}

// openReportStream subscribes to the adapter's private reports under the owner. Startup cancellation (the
// borrower's or the caller's context) applies only until the subscription completes; the accepted stream then
// belongs to the account service. A failed or cancelled setup drains the stream it may have opened and freezes
// the account when the drain fails.
func (s *SharedAccount) openReportStream(b *SharedAccountBorrow, callerCtx context.Context) (openedReports, error) {
	var opened openedReports
	source, ok := s.Opts.Adapter.(interface {
		Reports(context.Context) (<-chan BanexgStreamReport, error)
	})
	if !ok {
		s.Ready = false
		return opened, errors.New("execution: shared adapter has no private report stream")
	}
	var cancel context.CancelFunc
	err := s.Owner.DoLocal(s.Owner.Token(), func(ownerCtx context.Context) error {
		opened.ctx, cancel = context.WithCancel(ownerCtx)
		stopService := context.AfterFunc(s.Ctx, cancel)
		streamCancel := cancel
		cancel = func() { stopService(); streamCancel() }
		setupCtx, setupDone := joinedOperationContextFor(s.Opts.Timing.WithDefaults().OperationTimeout, ownerCtx, b.Ctx)
		defer setupDone()
		setupCtx, callerDone := joinedOperationContextFor(s.Opts.Timing.WithDefaults().OperationTimeout, setupCtx, callerCtx)
		defer callerDone()
		stopSetup := context.AfterFunc(setupCtx, streamCancel)
		var err error
		opened.stream, err = source.Reports(opened.ctx)
		stopSetup()
		if setupErr := setupCtx.Err(); err != nil || setupErr != nil {
			streamCancel()
			s.Ready = false
			var joinErr error
			if opened.stream != nil {
				joinErr = drainReportSource(opened.stream, s.Opts.Timing.WithDefaults().ReportJoinTimeout)
				if joinErr != nil {
					s.Ready = false
					freezeErr := s.FreezeFailure(detachedPersist(ownerCtx), "private-stream-setup-shutdown", s.Opts.Timing.Clock.NowMS())
					s.ReportShutdownErr = errors.Join(s.ReportShutdownErr, joinErr, freezeErr)
					joinErr = s.ReportShutdownErr
				}
			}
			return errors.Join(err, setupErr, joinErr)
		}
		return err
	})
	if err != nil {
		if cancel != nil {
			cancel()
		}
		return opened, err
	}
	if opened.stream == nil {
		cancel()
		s.Ready = false
		return opened, errors.New("execution: nil account report stream")
	}
	opened.cancel = cancel
	return opened, nil
}

// launchReportWorker records the worker's lifetime on the service and runs it on its own goroutine.
func (s *SharedAccount) launchReportWorker(opened openedReports, journal *lifecycle.Journal) {
	s.reportCancel = opened.cancel
	s.reportJournal = journal
	s.ReportDone = make(chan struct{})
	s.reportErrors = make(chan error, 1)
	done := s.ReportDone
	goroutine.Go(opened.ctx, "account.SharedAccount.launchReportWorker", func() {
		defer close(done)
		borrow := s.Borrow()
		defer borrow.Release()
		newReportWorker(opened.ctx, opened.cancel, s, borrow, opened.stream, journal).run()
	})
}

func (b *SharedAccountBorrow) ReportErrors() (<-chan error, error) {
	var result <-chan error
	err := b.Use(func(s *SharedAccount) error {
		if s.reportErrors == nil {
			return errors.New("execution: account reports not started")
		}
		result = s.reportErrors
		return nil
	})
	return result, err
}

// SubscribeCommitted projects already committed events outside the owner lock.
// Runtime callers must wrap callback admission and unregister at Stop.
func (b *SharedAccountBorrow) SubscribeCommitted(callback func()) (func(), error) {
	if callback == nil {
		return nil, errors.New("execution: committed callback required")
	}
	var id uint64
	err := b.Use(func(s *SharedAccount) error {
		if s.listeners == nil {
			s.listeners = map[uint64]func(){}
		}
		s.listenerSerial++
		id = s.listenerSerial
		s.listeners[id] = callback
		return nil
	})
	if err != nil {
		return nil, err
	}
	service := b.service
	return func() { service.Mu.Lock(); delete(service.listeners, id); service.Mu.Unlock() }, nil
}

func (s *SharedAccount) NotifyCommitted() {
	s.Mu.Lock()
	listeners := make([]func(), 0, len(s.listeners))
	for _, callback := range s.listeners {
		listeners = append(listeners, callback)
	}
	s.Mu.Unlock()
	for _, callback := range listeners {
		callback()
	}
}

// FreezeFailure records a distinct internally detected failure occurrence, even
// when a prior occurrence was reconciled at the same clock timestamp. Explicit
// externally supplied immutable events continue to use Freeze or CashEvent.
func (b *SharedAccountBorrow) FreezeFailure(reason string, now int64) error {
	return b.freezeFailure(reason, nil, now)
}

// FreezeFailureWithCause is FreezeFailure keeping the cause for the operator.
func (b *SharedAccountBorrow) FreezeFailureWithCause(reason string, cause error, now int64) error {
	return b.freezeFailure(reason, cause, now)
}

func (b *SharedAccountBorrow) freezeFailure(reason string, cause error, now int64) error {
	return b.Use(func(s *SharedAccount) error {
		s.Ready = false
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error { return s.freezeFailure(ctx, reason, cause, now) })
	})
}

func (b *SharedAccountBorrow) Freeze(id string, now int64) error {
	return b.Use(func(s *SharedAccount) error {
		s.Ready = false
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
			_, err := s.AccountStore.ApplyCashEvent(ctx, ledger.CashEvent{ID: id, Kind: ledger.ExternalCashChange, Postings: []ledger.CashPosting{{Amount: dnum.Zero}}, AtMS: now})
			return err
		})
	})
}

// ApplyExternalPosition is the explicit manual/forced trade path. Attribution
// remains unassigned unless configured takeover proves its opening history;
// liquidation never guesses an affected strategy by symbol.
func (b *SharedAccountBorrow) ApplyExternalPosition(event store.ExternalPositionEvent) (bool, error) {
	var applied bool
	err := b.Use(func(s *SharedAccount) error {
		s.Ready = false
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
			var err error
			applied, err = s.AccountStore.ApplyExternalPosition(ctx, event)
			if err == nil && s.Opts.TakeoverStrategy != "" {
				_, err = s.AccountStore.AutoTakeoverExternal(ctx, s.Opts.TakeoverStrategy, event.AtMS)
			}
			return err
		})
	})
	if err == nil {
		b.service.NotifyCommitted()
	}
	return applied, err
}

// ApplyFunding receives an authoritative signed account settlement. Late
// delivery is safe only while the affected virtual lots have not changed after
// settlement; otherwise admission is frozen until an attributed recovery is
// supplied. Historical closed lots participate in this check.
func (b *SharedAccountBorrow) ApplyFunding(event store.FundingSettlement) (bool, error) {
	var applied bool
	err := b.Use(func(s *SharedAccount) error {
		return s.Owner.DoLocal(s.Owner.Token(), func(ctx context.Context) error {
			var cursor int64
			late := false
			duplicate := false
			for {
				page, err := s.AccountStore.EventsAfter(ctx, cursor, 512)
				if err != nil {
					return err
				}
				if len(page) == 0 {
					break
				}
				for _, committed := range page {
					if committed.ID == event.ID {
						duplicate = true
					}
					activityAfterSettlement := false
					for _, entry := range committed.Ledger {
						if entry.QuantityDelta == 0 || entry.AtMS <= event.AtMS {
							continue
						}
						activityAfterSettlement = true
						break
					}
					if !activityAfterSettlement {
						continue
					}
					instrument, err := store.FundingActivityInstrument(ctx, s.AccountStore, committed)
					if err != nil {
						s.Ready = false
						freezeErr := s.FreezeFailure(ctx, "funding-history/"+event.ID, event.AtMS)
						return errors.Join(fmt.Errorf("execution: cannot classify funding history event %s: %w", committed.ID, err), freezeErr)
					}
					if instrument.ID == event.Instrument.ID {
						late = true
					}
				}
				cursor = page[len(page)-1].Checkpoint
			}
			if late && !duplicate {
				s.Ready = false
				freezeErr := s.FreezeFailure(ctx, "late-funding/"+event.ID, event.AtMS)
				return errors.Join(errors.New("execution: late funding settlement cannot use changed virtual lots"), freezeErr)
			}
			var err error
			applied, err = s.AccountStore.ApplyFunding(ctx, event)
			return err
		})
	})
	if err == nil && applied {
		b.service.NotifyCommitted()
	}
	return applied, err
}
