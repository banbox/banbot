package venue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg/errs"
)

func TestTransientAccountReadErrorTable(t *testing.T) {
	codes := map[string]int{
		"NetFail": errs.CodeNetFail, "Timeout": errs.CodeTimeout, "SystemBusy": errs.CodeSystemBusy,
		"ServerError": errs.CodeServerError, "RateLimit": errs.CodeRateLimit,
		"TemporarilyBanned": errs.CodeTemporarilyBanned, "ExecutionUnknown": errs.CodeExecutionUnknown,
	}
	for name, code := range codes {
		base := error(errs.NewMsg(code, "venue read failed"))
		for wrap, err := range map[string]error{
			"plain": base, "join": errors.Join(errors.New("ctx"), base), "wrapf": fmt.Errorf("stage: %w", base),
			"nested": fmt.Errorf("outer: %w", errors.Join(fmt.Errorf("inner: %w", base), errors.New("x"))),
		} {
			if !account.TransientAccountReadError(err) {
				t.Errorf("%s/%s must be transient", name, wrap)
			}
		}
	}
	if !account.TransientAccountReadError(context.DeadlineExceeded) || !account.TransientAccountReadError(fmt.Errorf("w: %w", context.DeadlineExceeded)) {
		t.Error("deadline exceeded must be transient")
	}
	if account.TransientAccountReadError(context.Canceled) || account.TransientAccountReadError(fmt.Errorf("w: %w", context.Canceled)) {
		t.Error("cancel must not be transient")
	}
	// a stopping market feed cancels the quote read; the joined stale quote must not freeze the account
	stopping := errors.Join(context.Canceled, ledger.ErrQuoteExpired("pending order quote stale or unavailable: X"))
	if !account.TransientAccountReadError(stopping) {
		t.Fatal("a canceled quote read with a stale quote must be transient")
	}
	if account.TransientAccountReadError(nil) {
		t.Error("nil must not be transient")
	}
	if account.TransientAccountReadError(errors.New("plain")) || account.TransientAccountReadError(errs.NewMsg(errs.CodeSymbolInvalid, "other code")) {
		t.Error("non-transient errors misclassified")
	}
	// A typed-nil *errs.Error is never produced as a non-nil error by the code
	// under test; the guarded helper converts it to a true nil interface.
	guarded := func(e *errs.Error) error {
		if e == nil {
			return nil
		}
		return e
	}
	var typedNil *errs.Error
	if account.TransientAccountReadError(guarded(typedNil)) {
		t.Error("guarded typed nil must not be transient")
	}
}

// reportFake wraps the paper venue with a controllable private report stream,
// snapshot and funding recovery.
type reportFake struct {
	*PaperAdapter
	reports chan account.BanexgStreamReport
	borrow  *account.SharedAccountBorrow

	mu           sync.Mutex
	snapErr      error
	recoverErr   error
	queryErr     error
	recoverCalls int
	snapCalls    int
	onRecover    func(context.Context, *account.SharedAccountBorrow) error
	feesDue      bool
}

func (a *reportFake) CompleteFees(context.Context) ([]ledger.FillReport, error) { return nil, nil }

func (a *reportFake) FeesOutstanding(context.Context) bool {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.feesDue
}

func (a *reportFake) Reports(ctx context.Context) (<-chan account.BanexgStreamReport, error) {
	go func() { <-ctx.Done(); close(a.reports) }()
	return a.reports, nil
}

func (a *reportFake) Query(ctx context.Context, client, exchangeID string) (ledger.QueryResult, error) {
	a.mu.Lock()
	err := a.queryErr
	a.mu.Unlock()
	if err != nil {
		return ledger.QueryResult{}, err
	}
	return a.PaperAdapter.Query(ctx, client, exchangeID)
}

func (a *reportFake) Snapshot(ctx context.Context) (ledger.VenueSnapshot, error) {
	a.mu.Lock()
	a.snapCalls++
	err := a.snapErr
	a.mu.Unlock()
	if err != nil {
		return ledger.VenueSnapshot{}, err
	}
	return a.PaperAdapter.Snapshot(ctx)
}

func (a *reportFake) RecoverCash(ctx context.Context, b *account.SharedAccountBorrow) error {
	a.mu.Lock()
	a.recoverCalls++
	err, hook := a.recoverErr, a.onRecover
	a.mu.Unlock()
	if err != nil {
		return err
	}
	if hook != nil {
		return hook(ctx, b)
	}
	return nil
}

func (a *reportFake) Set(f func()) { a.mu.Lock(); f(); a.mu.Unlock() }

func (a *reportFake) counts() (recover, snap int) {
	a.mu.Lock()
	defer a.mu.Unlock()
	return a.recoverCalls, a.snapCalls
}

type reportRig struct {
	t         *testing.T
	b         *account.SharedAccountBorrow
	fake      *reportFake
	committed chan struct{}
	errs      <-chan error
}

func newReportRig(t *testing.T, timing ...account.ExecutionTiming) *reportRig {
	t.Helper()
	b, venue := strategyService(t, true)
	fake := &reportFake{PaperAdapter: venue, reports: make(chan account.BanexgStreamReport, 8), borrow: b}
	b.Service().Opts.Adapter = fake
	if len(timing) > 0 {
		b.Service().Opts.Timing = timing[0]
	}
	rig := &reportRig{t: t, b: b, fake: fake, committed: make(chan struct{}, 64)}
	unsubscribe, err := b.SubscribeCommitted(func() {
		select {
		case rig.committed <- struct{}{}:
		default:
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(unsubscribe)
	if err := b.StartReports(); err != nil {
		t.Fatal(err)
	}
	if rig.errs, err = b.ReportErrors(); err != nil {
		t.Fatal(err)
	}
	return rig
}

func (r *reportRig) drain() {
	for {
		select {
		case <-r.committed:
		case <-time.After(150 * time.Millisecond):
			return
		}
	}
}

// wake drives the same reconcile("private-account") closure as a periodic tick.
func (r *reportRig) wake() {
	r.t.Helper()
	r.drain()
	r.fake.reports <- account.BanexgStreamReport{AccountChanged: true}
	select {
	case <-r.committed:
	case <-r.b.Service().ReportDone:
		return
	case <-time.After(30 * time.Second):
		r.t.Fatal("worker did not process the wake-up")
	}
	r.drain()
}

func (r *reportRig) ready() bool {
	r.b.Service().Mu.Lock()
	defer r.b.Service().Mu.Unlock()
	return r.b.Service().Ready
}

func (r *reportRig) alive() bool {
	select {
	case <-r.b.Service().ReportDone:
		return false
	default:
		return true
	}
}

func (r *reportRig) frozen() bool {
	s, err := r.b.Snapshot(context.Background())
	if err != nil {
		r.t.Fatal(err)
	}
	return s.RiskFrozen
}

func (r *reportRig) assertHealthy(what string) {
	r.t.Helper()
	if r.frozen() || !r.alive() {
		r.t.Fatalf("%s: account frozen=%v worker alive=%v", what, r.frozen(), r.alive())
	}
	select {
	case err := <-r.errs:
		r.t.Fatalf("%s: unexpected report error %v", what, err)
	default:
	}
}

var seq int

func (r *reportRig) createCommand() account.PendingCommand {
	seq++
	c := pendingCreate(fmt.Sprintf("create-%d", seq), "a")
	c.Lot = ledger.VirtualLotID(fmt.Sprintf("lot-a-%d", seq))
	return c
}

func (r *reportRig) wantNotReady() {
	r.t.Helper()
	_, err := r.b.ApplyPendingCommand(context.Background(), r.createCommand(), 12)
	if code, ok := account.RejectionCode(err); !ok || code != account.RejectAccountNotReady {
		r.t.Fatalf("want typed account_not_ready, got %v", err)
	}
	cancel := account.PendingCommand{ID: fmt.Sprintf("cancel-%d", seq), Strategy: "a", Lot: "lot-a", Action: account.PendingCancelEntry}
	_, err = r.b.ApplyPendingCommand(context.Background(), cancel, 12)
	if err == nil {
		r.t.Fatal("non-create command accepted while unready")
	}
	if code, ok := account.RejectionCode(err); ok {
		r.t.Fatalf("non-create command must keep the hard error, got typed %s", code)
	}
}

func (r *reportRig) wantAccepted() {
	r.t.Helper()
	if _, err := r.b.ApplyPendingCommand(context.Background(), r.createCommand(), 12); err != nil {
		r.t.Fatalf("create refused after recovery: %v", err)
	}
}

func TestReportWorkerTransientFundingFailureDoesNotFreeze(t *testing.T) {
	rig := newReportRig(t)
	rig.fake.Set(func() { rig.fake.recoverErr = error(errs.NewMsg(errs.CodeRateLimit, "income rate limited")) })
	rig.wake()
	if n, _ := rig.fake.counts(); n != 1 {
		t.Fatalf("first reconcile must fetch funding once, got %d", n)
	}
	rig.assertHealthy("after rate-limited funding fetch")
	if !rig.ready() {
		t.Fatal("reconcile without settlement must still make the account ready")
	}
	rig.wake() // backoff: the scheduled fetch is not retried at once
	if n, _ := rig.fake.counts(); n != 1 {
		t.Fatalf("funding fetched during retry backoff: %d", n)
	}
	rig.fake.Set(func() { rig.fake.recoverErr = nil })
	rig.wake()
	rig.assertHealthy("after funding recovered")
	rig.wantAccepted()
}

func TestReportWorkerTransientSnapshotFailureSkipsTick(t *testing.T) {
	for name, cause := range map[string]error{
		"net-fail": error(errs.NewMsg(errs.CodeNetFail, "network down")),
		"deadline": fmt.Errorf("snapshot: %w", context.DeadlineExceeded),
	} {
		t.Run(name, func(t *testing.T) {
			rig := newReportRig(t)
			rig.wake()
			rig.assertHealthy("baseline")
			rig.fake.Set(func() { rig.fake.snapErr = cause })
			rig.wake()
			rig.assertHealthy("after transient snapshot failure")
			if rig.ready() {
				t.Fatal("account must be unready while the snapshot fails")
			}
			rig.wantNotReady()
			rig.wake()
			rig.assertHealthy("persisting outage")
			rig.fake.Set(func() { rig.fake.snapErr = nil })
			rig.wake()
			rig.assertHealthy("after recovery")
			if !rig.ready() {
				t.Fatal("account not ready after the venue recovered")
			}
			rig.wantAccepted()
		})
	}
}

func TestReportWorkerNonTransientFundingFailureFreezesAndStops(t *testing.T) {
	rig := newReportRig(t)
	rig.fake.Set(func() { rig.fake.recoverErr = errors.New("funding payload corrupt") })
	rig.wake()
	select {
	case <-rig.b.Service().ReportDone:
	case <-time.After(30 * time.Second):
		t.Fatal("worker survived a non-transient funding failure")
	}
	if !rig.frozen() || rig.ready() {
		t.Fatal("non-transient funding failure did not fail closed")
	}
	select {
	case err := <-rig.errs:
		if err == nil {
			t.Fatal("nil report error")
		}
	case <-time.After(time.Second):
		t.Fatal("failure not reported")
	}
}

func TestReportWorkerPersistentCashMismatchFreezesAndStops(t *testing.T) {
	rig := newReportRig(t)
	rig.wake()
	rig.assertHealthy("baseline")
	before, _ := rig.fake.counts()
	if err := rig.fake.ApplyCash(context.Background(), dnum.NewFromInt(7)); err != nil { // external change, no funding record
		t.Fatal(err)
	}
	rig.wake()
	select {
	case <-rig.b.Service().ReportDone:
	case <-time.After(30 * time.Second):
		t.Fatal("worker survived a genuine cash mismatch")
	}
	if after, _ := rig.fake.counts(); after != before+1 {
		t.Fatalf("mismatch must fetch funding exactly once on demand: %d -> %d", before, after)
	}
	if !rig.frozen() || rig.ready() {
		t.Fatal("genuine cash mismatch did not fail closed")
	}
}

// Venue cash that differs while an order's fee is still to be read from its fills is that fee: the account waits,
// not ready, instead of freezing. Without an outstanding fee the same difference freezes it.
func TestReportWorkerCashMismatchWaitsForOutstandingFees(t *testing.T) {
	rig := newReportRig(t)
	rig.wake()
	rig.assertHealthy("baseline")
	rig.fake.Set(func() { rig.fake.feesDue = true })
	if err := rig.fake.ApplyCash(context.Background(), dnum.NewFromInt(-7)); err != nil {
		t.Fatal(err)
	}
	rig.wake()
	rig.assertHealthy("fee outstanding")
	rig.fake.Set(func() { rig.fake.feesDue = false })
	rig.wake()
	select {
	case <-rig.b.Service().ReportDone:
	case <-time.After(30 * time.Second):
		t.Fatal("worker survived a genuine cash mismatch")
	}
	if !rig.frozen() {
		t.Fatal("genuine cash mismatch did not fail closed")
	}
}

func TestReportWorkerSnapshotFailureNonTransientFreezes(t *testing.T) {
	rig := newReportRig(t)
	rig.fake.Set(func() { rig.fake.snapErr = errors.New("balance payload corrupt") })
	rig.wake()
	select {
	case <-rig.b.Service().ReportDone:
	case <-time.After(30 * time.Second):
		t.Fatal("worker survived a non-transient snapshot failure")
	}
	if !rig.frozen() {
		t.Fatal("non-transient snapshot failure did not freeze")
	}
}

func TestReportWorkerFundingFetchedOnDemandAfterCashChange(t *testing.T) {
	rig := newReportRig(t)
	var pendingFunding dnum.Dec // settlement the venue has published but the ledger lacks
	rig.fake.Set(func() {
		rig.fake.onRecover = func(ctx context.Context, b *account.SharedAccountBorrow) error {
			if pendingFunding.IsZero() {
				return nil
			}
			_, err := b.ApplyFunding(store.FundingSettlement{ID: "funding/1", Instrument: ledgerInstrument(), Mark: intentPrice("100"), Rate: intentPrice("0.0001"), AccountAmount: pendingFunding, AtMS: time.Now().UnixMilli()})
			return err
		}
	})
	rig.wake()
	if n, _ := rig.fake.counts(); n != 1 {
		t.Fatalf("first reconcile fetches funding once, got %d", n)
	}
	for i := 0; i < 3; i++ { // no cash change: no more fetches within the interval
		rig.wake()
	}
	if n, _ := rig.fake.counts(); n != 1 {
		t.Fatalf("funding refetched without cash change: %d", n)
	}
	rig.assertHealthy("baseline")
	rig.fake.Set(func() { pendingFunding = intentPrice("5") })
	if err := rig.fake.ApplyCash(context.Background(), intentPrice("5")); err != nil { // venue pays the settlement
		t.Fatal(err)
	}
	rig.wake()
	if n, _ := rig.fake.counts(); n != 2 {
		t.Fatalf("cash mismatch must trigger exactly one on-demand fetch, got %d", n)
	}
	rig.assertHealthy("after on-demand funding")
	if !rig.ready() {
		t.Fatal("account not ready after funding explained the mismatch")
	}
	snapshot, err := rig.b.Snapshot(context.Background())
	if err != nil || !snapshot.AccountSettledCash.Equal(intentPrice("1005")) {
		t.Fatal("funding not committed to the ledger", snapshot.AccountSettledCash, err)
	}
	rig.wantAccepted()
}

// The first periodic tick reconciles (one venue snapshot) and fetches funding; later ticks within
// ReconcileInterval take no venue snapshot and do not refetch funding, and a transient failure never freezes.
// The tick is shortened; the worker reads the injected clock on every tick, so counting clock reads counts ticks
// without waiting on wall time.
func TestReportWorkerPeriodicTicksFetchFundingAtMostPerInterval(t *testing.T) {
	var reads atomic.Int64
	rig := newReportRig(t, account.ExecutionTiming{ReportTick: 5 * time.Millisecond, Clock: func() time.Time { reads.Add(1); return time.Now() }})
	rig.fake.Set(func() { rig.fake.recoverErr = error(errs.NewMsg(errs.CodeRateLimit, "income rate limited")) })
	waitUntil(t, "the periodic tick", 30*time.Second, func() bool { _, snap := rig.fake.counts(); return snap >= 1 })
	// every tick reads the clock at least once and a tick reads it at most a handful of times: this many
	// reads cover several ticks inside the interval
	start := reads.Load()
	waitUntil(t, "more ticks inside the interval", 30*time.Second, func() bool { return reads.Load() >= start+200 })
	if _, snap := rig.fake.counts(); snap != 1 {
		t.Fatalf("ticks inside ReconcileInterval took %d venue snapshots, want 1", snap)
	}
	if n, _ := rig.fake.counts(); n != 1 {
		t.Fatalf("periodic ticks fetched funding %d times", n)
	}
	rig.assertHealthy("after periodic ticks")
	if !rig.ready() {
		t.Fatal("periodic reconcile did not ready the account")
	}
}

func TestReportWorkerOrderReportCommitsRecoveredFillDespiteTransientReconcileFailure(t *testing.T) {
	rig := newReportRig(t)
	rig.wake()
	now := int64(10) // the fixture's account quote is valid until 1000
	update := strategyRequest("a", "fill", now, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "lot-fill", SignedSteps: 3})
	input := &update.Requests[0]
	input.Quote = ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: now, ReceivedMS: now, ValidUntilMS: 1000, Bar: now}
	constraint := contributor(rig.b.Service().AccountStore, "a", "lot-fill", ledger.Buy, 3, "99", "0")
	constraint.Conditions.PostOnly = true
	constraint.Conditions.ExpiresAtMS = 900
	input.IntentConstraints = []ledger.EligibleIntent{constraint}
	if err := rig.b.RebalanceStrategy(update, now); err != nil {
		t.Fatal(err)
	}
	// The venue fills the resting order; the stream then reports its identity.
	if _, err := rig.fake.AdvanceQuote(context.Background(), "BTC", ledger.VisibleQuote{Bid: intentPrice("98"), Ask: intentPrice("98"), AtMS: now + 1, ReceivedMS: now + 1, ValidUntilMS: 1000, Bar: now + 1}, now+1); err != nil {
		t.Fatal(err)
	}
	snapshot, err := rig.b.Snapshot(context.Background())
	if err != nil || len(snapshot.Orders) == 0 {
		t.Fatal("no order to report", snapshot.Orders, err)
	}
	orderID := snapshot.Orders[0].Intent.ID
	for _, lot := range snapshot.Lots {
		if lot.ID == "lot-fill" && lot.SignedSteps != 0 {
			t.Fatal("fixture fill already committed", lot)
		}
	}
	rig.drain()
	rig.fake.Set(func() { rig.fake.snapErr = error(errs.NewMsg(errs.CodeNetFail, "network down")) })
	rig.fake.reports <- account.BanexgStreamReport{OrderID: orderID}
	select {
	case <-rig.committed:
	case <-rig.b.Service().ReportDone:
		t.Fatal("worker stopped on a transient reconcile failure")
	case <-time.After(30 * time.Second):
		t.Fatal("committed listeners not notified for the recovered fill")
	}
	rig.drain()
	rig.assertHealthy("order report with transient reconcile failure")
	after, err := rig.b.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var filled int64
	for _, lot := range after.Lots {
		if lot.ID == "lot-fill" {
			filled = lot.SignedSteps
		}
	}
	if filled != 3 {
		t.Fatal("recovered fill was not committed to the ledger", filled, after.Lots)
	}
	if rig.ready() {
		t.Fatal("account must stay unready until reconciliation succeeds")
	}
	rig.fake.Set(func() { rig.fake.snapErr = nil })
	rig.wake()
	rig.assertHealthy("after recovery")
	if !rig.ready() {
		t.Fatal("not ready after recovery")
	}
}

// A transient failure reading the reported order (the network, or the price of a fee paid in another asset) leaves
// the account unready; the next periodic reconciliation reads the order again. It must not freeze the account.
func TestReportWorkerTransientOrderQueryDoesNotFreeze(t *testing.T) {
	rig := newReportRig(t)
	rig.wake()
	now := int64(10)
	update := strategyRequest("a", "fill", now, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "lot-fill", SignedSteps: 3})
	input := &update.Requests[0]
	input.Quote = ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: now, ReceivedMS: now, ValidUntilMS: 1000, Bar: now}
	constraint := contributor(rig.b.Service().AccountStore, "a", "lot-fill", ledger.Buy, 3, "99", "0")
	constraint.Conditions.PostOnly = true
	constraint.Conditions.ExpiresAtMS = 900
	input.IntentConstraints = []ledger.EligibleIntent{constraint}
	if err := rig.b.RebalanceStrategy(update, now); err != nil {
		t.Fatal(err)
	}
	if _, err := rig.fake.AdvanceQuote(context.Background(), "BTC", ledger.VisibleQuote{Bid: intentPrice("98"), Ask: intentPrice("98"), AtMS: now + 1, ReceivedMS: now + 1, ValidUntilMS: 1000, Bar: now + 1}, now+1); err != nil {
		t.Fatal(err)
	}
	snapshot, err := rig.b.Snapshot(context.Background())
	if err != nil || len(snapshot.Orders) == 0 {
		t.Fatal("no order to report", snapshot.Orders, err)
	}
	rig.drain()
	rig.b.Service().Executor.Adapter = rig.fake // order queries of the executor go through the fake too
	rig.fake.Set(func() { rig.fake.queryErr = error(errs.NewMsg(errs.CodeSystemBusy, "no price yet")) })
	rig.fake.reports <- account.BanexgStreamReport{OrderID: snapshot.Orders[0].Intent.ID}
	rig.drain()
	if rig.frozen() || !rig.alive() {
		t.Fatal("a transient order query froze the account or stopped the worker")
	}
	rig.fake.Set(func() { rig.fake.queryErr = nil })
	rig.wake()
	rig.assertHealthy("after the order can be read again")
	after, err := rig.b.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	var filled int64
	for _, lot := range after.Lots {
		if lot.ID == "lot-fill" {
			filled = lot.SignedSteps
		}
	}
	if filled != 3 || !rig.ready() {
		t.Fatal("fill not recovered", filled, rig.ready())
	}
}

// waitUntil polls cond until it holds or the limit passes.
func waitUntil(t *testing.T, what string, limit time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(time.Millisecond)
	}
}

// A reconciliation cycle (working-order refresh, funding fetch, venue snapshot) marks the account unready for its
// whole length, across several critical sections. A new entry arriving inside the cycle must not be refused as
// "not reconciled": the cycle is routine and ends ready, so the command waits for it and is then admitted.
func TestReportWorkerCycleDoesNotRefuseAnEntryArrivingInsideIt(t *testing.T) {
	rig := newReportRig(t)
	inside, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	unblock := func() { releaseOnce.Do(func() { close(release) }) }
	t.Cleanup(unblock) // a failing run must not leave the worker parked in the fetch
	rig.fake.Set(func() {
		rig.fake.onRecover = func(context.Context, *account.SharedAccountBorrow) error {
			close(inside)
			<-release
			return nil
		}
	})
	rig.fake.reports <- account.BanexgStreamReport{AccountChanged: true}
	select {
	case <-inside:
	case <-time.After(30 * time.Second):
		t.Fatal("the reconcile cycle did not start")
	}
	if rig.ready() {
		t.Fatal("the cycle must have the account unready while it runs")
	}
	done := make(chan error, 1)
	go func() {
		_, err := rig.b.ApplyPendingCommand(context.Background(), rig.createCommand(), 12)
		done <- err
	}()
	select {
	case err := <-done:
		t.Fatalf("an entry was decided inside the cycle: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	unblock()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("an entry waiting for a routine cycle was refused: %v", err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the entry never resumed after the cycle")
	}
}

// A pending tick reads each quote more than once (the gather, the mark read of account risk, the plan): the clock
// moves between the reads, so a quote that was valid at the gather can be expired at the plan. That says nothing
// about the ledger; the tick is skipped and the next one reads a fresh quote. It must never freeze the account
// (a frozen account refuses every later entry).
func TestReportWorkerQuoteExpiringInsideATickDoesNotFreeze(t *testing.T) {
	rig := newReportRig(t)
	if _, err := rig.b.ApplyPendingCommand(context.Background(), rig.createCommand(), 12); err != nil {
		t.Fatal(err) // limit 90 under the 100 quote: the entry rests
	}
	var reads atomic.Int32
	var armed atomic.Bool
	svc := rig.b.Service()
	svc.Mu.Lock()
	market := svc.Markets["BTC"]
	market.Quote = func(_ context.Context, _ string, now int64) (ledger.VisibleQuote, error) {
		valid := now + 60_000
		if armed.Load() && reads.Add(1) > 1 { // the first read of a tick is fresh, every later one has expired
			valid = now
		}
		return ledger.VisibleQuote{Bid: intentPrice("85"), Ask: intentPrice("85"), AtMS: now, ReceivedMS: now, ValidUntilMS: valid, Bar: now}, nil
	}
	svc.Markets["BTC"] = market
	svc.Mu.Unlock()
	armed.Store(true)
	rig.wake()
	if reads.Load() < 2 {
		t.Fatalf("the tick read the quote %d times: the expiry path was not exercised", reads.Load())
	}
	rig.assertHealthy("a quote expired inside the tick")
	if !rig.ready() {
		t.Fatal("a skipped tick left the account unready")
	}
	armed.Store(false)
	rig.wake()
	rig.assertHealthy("after the quote is fresh again")
}

// A report whose order cannot be queried because of the network neither freezes the account nor ends the worker.
func TestReportWorkerNetworkFailureOnOrderQueryKeepsRunning(t *testing.T) {
	rig := newReportRig(t)
	rig.wake()
	now := int64(10) // the fixture's account quote is valid until 1000
	update := strategyRequest("a", "fill", now, account.StrategyTargetsFull, ledger.ExecutableTarget{Lot: "lot-fill", SignedSteps: 3})
	input := &update.Requests[0]
	input.Quote = ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: now, ReceivedMS: now, ValidUntilMS: 1000, Bar: now}
	constraint := contributor(rig.b.Service().AccountStore, "a", "lot-fill", ledger.Buy, 3, "99", "0")
	constraint.Conditions.PostOnly = true
	constraint.Conditions.ExpiresAtMS = 900
	input.IntentConstraints = []ledger.EligibleIntent{constraint}
	if err := rig.b.RebalanceStrategy(update, now); err != nil {
		t.Fatal(err)
	}
	// The venue fills the resting order; the stream then reports its identity.
	if _, err := rig.fake.AdvanceQuote(context.Background(), "BTC", ledger.VisibleQuote{Bid: intentPrice("98"), Ask: intentPrice("98"), AtMS: now + 1, ReceivedMS: now + 1, ValidUntilMS: 1000, Bar: now + 1}, now+1); err != nil {
		t.Fatal(err)
	}
	snapshot, err := rig.b.Snapshot(context.Background())
	if err != nil || len(snapshot.Orders) == 0 {
		t.Fatal("no order to report", snapshot.Orders, err)
	}
	orderID := snapshot.Orders[0].Intent.ID
	for _, lot := range snapshot.Lots {
		if lot.ID == "lot-fill" && lot.SignedSteps != 0 {
			t.Fatal("fixture fill already committed", lot)
		}
	}
	rig.drain()
	if err := rig.b.Use(func(s *account.SharedAccount) error { s.Executor.Adapter = rig.fake; return nil }); err != nil {
		t.Fatal(err)
	}
	rig.fake.Set(func() { rig.fake.queryErr = error(errs.NewMsg(errs.CodeNetFail, "unexpected EOF")) })
	rig.fake.reports <- account.BanexgStreamReport{OrderID: orderID}
	select {
	case <-rig.committed:
	case <-rig.b.Service().ReportDone:
		t.Fatal("worker stopped on a transient order query failure")
	case <-time.After(time.Second):
	}
	rig.assertHealthy("order report with a failing order query")
	rig.fake.Set(func() { rig.fake.queryErr = nil })
	rig.wake()
	rig.assertHealthy("after recovery")
	if !rig.ready() {
		t.Fatal("not ready after recovery")
	}
}
