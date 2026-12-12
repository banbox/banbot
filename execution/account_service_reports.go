package execution

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/internal/lifecycle"
)

const privateReportJoinTimeout = 15 * time.Second

// reconcileRaceAttempts bounds refresh+reconcile runs per tick when the venue
// state moved between the two steps; reconcileRacePause separates them.
const reconcileRaceAttempts = 3

// reconcileRaceError excludes the cash mismatch, which settleAndReconcile
// already retries after an on-demand funding fetch.
func reconcileRaceError(err error) bool {
	return errors.Is(err, ErrReconciliationOrderAbsent) || errors.Is(err, ErrReconciliationPositionMismatch)
}

// Serialize checkpoint capture and commit under the service's exclusive store
// lease. Each committed failure advances the durable checkpoint; a later
// service lifecycle therefore cannot reuse an earlier immutable event ID.
// Close joins each drain once and retains its result, including failed commits.
func (s *SharedAccount) freezeFailure(ctx context.Context, reason string, now int64) error {
	s.failureFreezeMu.Lock()
	defer s.failureFreezeMu.Unlock()
	snapshot, err := s.store.Snapshot(ctx)
	if err != nil {
		return err
	}
	event := CashEvent{ID: fmt.Sprintf("%s/%d", reason, snapshot.Checkpoint), Kind: ExternalCashChange, Postings: []CashPosting{{Amount: dnum.Zero}}, AtMS: now}
	_, err = s.store.ApplyCashEvent(ctx, event)
	return err
}

// The source must close its report channel after cancellation and join its
// transport in Adapter.Close. A broken source cannot hold the core Join forever.
func (s *SharedAccount) reportShutdownFailure(cause error) {
	// Process.Close has already stopped owner admission. The service still owns
	// the open store and joins this worker before Store.Close, so commit only the
	// idempotent risk freeze directly; never resume exchange work after stop.
	freezeErr := s.freezeFailure(context.Background(), "private-stream-shutdown", time.Now().UnixMilli())
	err := errors.Join(cause, freezeErr)
	s.mu.Lock()
	s.ready = false
	s.reportShutdownErr = errors.Join(s.reportShutdownErr, err)
	s.mu.Unlock()
	select {
	case s.reportErrors <- err:
	default:
	}
}

func drainReportSource(stream <-chan BanexgStreamReport) error {
	timer := time.NewTimer(privateReportJoinTimeout)
	defer timer.Stop()
	queued := 0
	for {
		select {
		case _, ok := <-stream:
			if !ok {
				if queued > 0 {
					return fmt.Errorf("execution: %d private recovery hints remain unsettled after cancellation; durable orders require startup recovery", queued)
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
	if err := drainReportSource(stream); err != nil {
		s.reportShutdownFailure(err)
	}
}

// StartReports starts exactly one process-owned private account stream. The
// adapter stream provides identity wake-ups; only authoritative recovery queries
// mutate fills. Stream failure/unknown identity persists a risk freeze.
func (b *SharedAccountBorrow) StartReports() error {
	return b.StartReportsContext(b.ctx)
}

// Startup cancellation applies only until registration completes. The accepted
// stream then belongs to the account service, independently of its borrower.
func (b *SharedAccountBorrow) StartReportsContext(callerCtx context.Context) error {
	return b.StartObservedReports(callerCtx, nil)
}

// StartObservedReports starts the private report worker once: check the state of a previous start, open the
// stream under the owner, then hand it to the worker goroutine (account_report_worker.go).
func (b *SharedAccountBorrow) StartObservedReports(callerCtx context.Context, journal *lifecycle.Journal) error {
	return b.use(func(s *SharedAccount) error {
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
	if s.reportDone == nil {
		return false, nil
	}
	select {
	case <-s.reportDone:
		s.ready = false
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
	source, ok := s.opts.Adapter.(interface {
		Reports(context.Context) (<-chan BanexgStreamReport, error)
	})
	if !ok {
		s.ready = false
		return opened, errors.New("execution: shared adapter has no private report stream")
	}
	var cancel context.CancelFunc
	err := s.owner.DoLocal(s.owner.Token(), func(ownerCtx context.Context) error {
		opened.ctx, cancel = context.WithCancel(ownerCtx)
		stopService := context.AfterFunc(s.ctx, cancel)
		streamCancel := cancel
		cancel = func() { stopService(); streamCancel() }
		setupCtx, setupDone := joinedOperationContext(ownerCtx, b.ctx)
		defer setupDone()
		setupCtx, callerDone := joinedOperationContext(setupCtx, callerCtx)
		defer callerDone()
		stopSetup := context.AfterFunc(setupCtx, streamCancel)
		var err error
		opened.stream, err = source.Reports(opened.ctx)
		stopSetup()
		if setupErr := setupCtx.Err(); err != nil || setupErr != nil {
			streamCancel()
			s.ready = false
			var joinErr error
			if opened.stream != nil {
				joinErr = drainReportSource(opened.stream)
				if joinErr != nil {
					s.ready = false
					freezeErr := s.freezeFailure(context.Background(), "private-stream-setup-shutdown", time.Now().UnixMilli())
					s.reportShutdownErr = errors.Join(s.reportShutdownErr, joinErr, freezeErr)
					joinErr = s.reportShutdownErr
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
		s.ready = false
		return opened, errors.New("execution: nil account report stream")
	}
	opened.cancel = cancel
	return opened, nil
}

// launchReportWorker records the worker's lifetime on the service and runs it on its own goroutine.
func (s *SharedAccount) launchReportWorker(opened openedReports, journal *lifecycle.Journal) {
	s.reportCancel = opened.cancel
	s.reportDone = make(chan struct{})
	s.reportErrors = make(chan error, 1)
	done := s.reportDone
	go func() {
		defer close(done)
		borrow := s.Borrow()
		defer borrow.Release()
		newReportWorker(opened.ctx, opened.cancel, s, borrow, opened.stream, journal).run()
	}()
}

func (b *SharedAccountBorrow) ReportErrors() (<-chan error, error) {
	var result <-chan error
	err := b.use(func(s *SharedAccount) error {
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
	err := b.use(func(s *SharedAccount) error {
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
	return func() { service.mu.Lock(); delete(service.listeners, id); service.mu.Unlock() }, nil
}
func (s *SharedAccount) notifyCommitted() {
	s.mu.Lock()
	listeners := make([]func(), 0, len(s.listeners))
	for _, callback := range s.listeners {
		listeners = append(listeners, callback)
	}
	s.mu.Unlock()
	for _, callback := range listeners {
		callback()
	}
}

// FreezeFailure records a distinct internally detected failure occurrence, even
// when a prior occurrence was reconciled at the same clock timestamp. Explicit
// externally supplied immutable events continue to use Freeze or CashEvent.
func (b *SharedAccountBorrow) FreezeFailure(reason string, now int64) error {
	return b.use(func(s *SharedAccount) error {
		s.ready = false
		return s.owner.DoLocal(s.owner.Token(), func(ctx context.Context) error { return s.freezeFailure(ctx, reason, now) })
	})
}

func (b *SharedAccountBorrow) Freeze(id string, now int64) error {
	return b.use(func(s *SharedAccount) error {
		s.ready = false
		return s.owner.DoLocal(s.owner.Token(), func(ctx context.Context) error {
			_, err := s.store.ApplyCashEvent(ctx, CashEvent{ID: id, Kind: ExternalCashChange, Postings: []CashPosting{{Amount: dnum.Zero}}, AtMS: now})
			return err
		})
	})
}

// ApplyExternalPosition is the explicit manual/forced trade path. Attribution
// remains unassigned unless configured takeover proves its opening history;
// liquidation never guesses an affected strategy by symbol.
func (b *SharedAccountBorrow) ApplyExternalPosition(event ExternalPositionEvent) (bool, error) {
	var applied bool
	err := b.use(func(s *SharedAccount) error {
		s.ready = false
		return s.owner.DoLocal(s.owner.Token(), func(ctx context.Context) error {
			var err error
			applied, err = s.store.ApplyExternalPosition(ctx, event)
			if err == nil && s.opts.TakeoverStrategy != "" {
				_, err = s.store.AutoTakeoverExternal(ctx, s.opts.TakeoverStrategy, event.AtMS)
			}
			return err
		})
	})
	if err == nil {
		b.service.notifyCommitted()
	}
	return applied, err
}

// Committed quantity activity identifies its instrument through its source
// type. RealAccountFill has no virtual lot, but its immutable order does.
func fundingActivityInstrument(ctx context.Context, store *Store, event CommittedEvent) (Instrument, error) {
	var instrument Instrument
	switch event.Kind {
	case "ExchangeFill":
		var report FillReport
		if err := json.Unmarshal(event.Payload, &report); err != nil {
			return instrument, err
		}
		if report.OrderID == "" {
			return instrument, errors.New("execution: funding history fill lacks order identity")
		}
		order, err := store.Order(ctx, report.OrderID)
		if err != nil {
			return instrument, err
		}
		instrument = order.Intent.Instrument
	case "InternalFill":
		var match InternalMatch
		if err := json.Unmarshal(event.Payload, &match); err != nil {
			return instrument, err
		}
		instrument = match.Instrument
	case "TerminalSettlement":
		var terminal TerminalSettlement
		if err := json.Unmarshal(event.Payload, &terminal); err != nil {
			return instrument, err
		}
		instrument = terminal.Instrument
	case "OptionExpiry":
		var expiry OptionExpiry
		if err := json.Unmarshal(event.Payload, &expiry); err != nil {
			return instrument, err
		}
		instrument = expiry.Instrument
	case "ExternalAttribution":
		var attribution ExternalAttribution
		if err := json.Unmarshal(event.Payload, &attribution); err != nil {
			return instrument, err
		}
		instrument = attribution.Instrument
	case string(ExternalCashChange), string(Liquidation):
		var external ExternalPositionEvent
		if err := json.Unmarshal(event.Payload, &external); err != nil {
			return instrument, err
		}
		instrument = external.Instrument
	default:
		return instrument, fmt.Errorf("execution: unsupported funding history activity %s", event.Kind)
	}
	if err := instrument.Validate(); err != nil {
		return instrument, err
	}
	return instrument, nil
}

// ApplyFunding receives an authoritative signed account settlement. Late
// delivery is safe only while the affected virtual lots have not changed after
// settlement; otherwise admission is frozen until an attributed recovery is
// supplied. Historical closed lots participate in this check.
func (b *SharedAccountBorrow) ApplyFunding(event FundingSettlement) (bool, error) {
	var applied bool
	err := b.use(func(s *SharedAccount) error {
		return s.owner.DoLocal(s.owner.Token(), func(ctx context.Context) error {
			var cursor int64
			late := false
			duplicate := false
			for {
				page, err := s.store.EventsAfter(ctx, cursor, 512)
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
					instrument, err := fundingActivityInstrument(ctx, s.store, committed)
					if err != nil {
						s.ready = false
						freezeErr := s.freezeFailure(ctx, "funding-history/"+event.ID, event.AtMS)
						return errors.Join(fmt.Errorf("execution: cannot classify funding history event %s: %w", committed.ID, err), freezeErr)
					}
					if instrument.ID == event.Instrument.ID {
						late = true
					}
				}
				cursor = page[len(page)-1].Checkpoint
			}
			if late && !duplicate {
				s.ready = false
				freezeErr := s.freezeFailure(ctx, "late-funding/"+event.ID, event.AtMS)
				return errors.Join(errors.New("execution: late funding settlement cannot use changed virtual lots"), freezeErr)
			}
			var err error
			applied, err = s.store.ApplyFunding(ctx, event)
			return err
		})
	})
	if err == nil && applied {
		b.service.notifyCommitted()
	}
	return applied, err
}
