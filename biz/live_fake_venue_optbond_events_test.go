package biz

// Venue-side events of options and bonds (expiry, coupon, redemption) in the live fake venue, while the engine
// runs and while it is down, and runtime restarts around them. See live_fake_venue_optbond_harness_test.go.

import (
	"context"
	"errors"
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)

const (
	fvOBOpenAt   = "2030-03-01 10:00"
	fvOBNextAt   = "2030-03-01 11:00"
	fvOBExpiryAt = "2030-06-14 15:00" // the bar that ends at the expiry 16:00 New York
)

// fvOBFeedTo walks the clock to the expiry: a bar of the underlying and of the option a day before, then the
// expiry bar with the fixing as the underlying's close.
func fvOBFeedTo(rt *fvRuntime, fixing float64) {
	fvBar(rt, fvUSStock, "2030-06-13 15:00", 104, nil)
	fvBar(rt, fvUSCall, "2030-06-13 15:00", 3.5, nil)
	fvBar(rt, fvUSStock, fvOBExpiryAt, fixing, nil)
	fvBar(rt, fvUSCall, fvOBExpiryAt, max(fixing-fvUSStrike, 0), nil)
}

// fvOBDown stops the runtime and moves the clock to ms: the engine is down while the world goes on.
func fvOBDown(rt *fvRuntime, atMS int64) {
	rt.stop()
	rt.w.clockMu.Lock()
	rt.w.last = max(rt.w.last, atMS)
	rt.w.clockMu.Unlock()
}

// fvOBRestart builds the runtime again over the same stores and venue books.
func fvOBRestart(t *testing.T, rt *fvRuntime) (*fvRuntime, *fvAccountRT) {
	t.Helper()
	rt.stop()
	nrt := rt.w.start()
	t.Cleanup(nrt.stop)
	return nrt, nrt.account(fvUSAccount)
}

// fvOBState is the ledger's cash and signed steps of the instruments.
type fvOBState struct {
	cash  float64
	steps map[string]int64
}

func fvOBSnap(t *testing.T, a *fvAccountRT, symbols ...string) fvOBState {
	t.Helper()
	snap, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	st := fvOBState{cash: snap.AccountSettledCash.InexactFloat64(), steps: map[string]int64{}}
	for _, s := range symbols {
		st.steps[s] = fvSteps(snap, s)
	}
	return st
}

// fvOBMatch asserts the ledger equals the venue (cash to the cent, positions exactly).
func fvOBMatch(t *testing.T, what string, a *fvAccountRT, v *fvVenue, symbols ...string) {
	t.Helper()
	st := fvOBSnap(t, a, symbols...)
	fvCashNear(t, what+": ledger cash vs venue", st.cash, v.cashNow())
	for _, s := range symbols {
		if st.steps[s] != int64(v.position(s)) {
			t.Errorf("%s: %s ledger steps %d, venue %v", what, s, st.steps[s], v.position(s))
		}
	}
}

// fvOBSame asserts two states are equal.
func fvOBSame(t *testing.T, what string, got, want fvOBState) {
	t.Helper()
	fvCashNear(t, what+": cash", got.cash, want.cash)
	for s, n := range want.steps {
		if got.steps[s] != n {
			t.Errorf("%s: %s steps %d, want %d", what, s, got.steps[s], n)
		}
	}
}

// fvOBReconcile reconciles the account now and fails when it does not hold.
func fvOBReconcile(t *testing.T, rt *fvRuntime, a *fvAccountRT, why string) {
	t.Helper()
	if err := a.borrow.Reconcile(why, rt.w.nowMS()); err != nil {
		t.Fatalf("%s: %v", why, err)
	}
}

func fvOBOpenCall(t *testing.T, rt *fvRuntime, v *fvVenue, a *fvAccountRT) {
	t.Helper()
	fvBar(rt, fvUSStock, fvOBOpenAt, 104, nil)
	fvOpenSide(t, rt, fvUSCall, fvOBOpenAt, fvOBNextAt, 3.5, false, 2)
	fvEventually(t, "the call order", func() bool { return len(v.createsOf(fvUSCall)) == 1 })
	fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, fvUSCall) == 2 })
	// the simulated clock runs ahead of real time: let the sender finish the order before the clock moves on
	a.mgr.FlushSends(5 * time.Second)
}

// fvOBRoundAccrued makes the venue charge the accrued interest the way the ledger books it: to the money scale of the bond (5 decimals: price tick 0.001 x multiplier 0.01) of the
// amount. The ledger reconciles the cash exactly (see TestLiveFakeVenueOptionBondEventBondCentRoundedAccrued).
func fvOBRoundAccrued(t *testing.T, rt *fvRuntime, v *fvVenue, boughtAt string, qty float64) {
	t.Helper()
	terms := fvUSBondTerms(t)
	per, err := terms.AccruedPerUnit(fvSettleDayMS(fvUSMS(t, boughtAt), rt.w.loc))
	if err != nil {
		t.Fatal(err)
	}
	v.setAccrued(fvUSBond, math.Round(per*qty*1e5)/1e5/qty)
}

func fvOBOpenBond(t *testing.T, rt *fvRuntime, v *fvVenue, a *fvAccountRT) {
	t.Helper()
	fvOBRoundAccrued(t, rt, v, fvOBNextAt, 100_000)
	fvOpenSide(t, rt, fvUSBond, fvOBOpenAt, fvOBNextAt, 99.5, false, 100_000)
	fvEventually(t, "the bond order", func() bool { return len(v.createsOf(fvUSBond)) == 1 })
	fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, fvUSBond) == 100_000 })
	a.mgr.FlushSends(5 * time.Second)
}

// 1. A long call expires in the money while the engine runs: the venue credits the intrinsic value, the ledger
// books the expiry at the fixing and equals the venue; another reconcile changes nothing.
func TestLiveFakeVenueOptionBondEventLongCallExpiryRunning(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	fvOBOpenCall(t, rt, v, a)
	fvOBFeedTo(rt, 110)
	got := v.expire(fvUSCall, 110)
	fvCashNear(t, "venue credit", got, 2*100*10)
	fvBar(rt, fvUSStock, "2030-06-14 16:00", 110, nil)
	fvEventually(t, "the call to leave the ledger", func() bool { return fvOBSnap(t, a, fvUSCall).steps[fvUSCall] == 0 })
	fvOBReconcile(t, rt, a, "after expiry")
	fvOBMatch(t, "after expiry", a, v, fvUSCall)
	before := fvOBSnap(t, a, fvUSCall)
	fvOBReconcile(t, rt, a, "again")
	fvOBSame(t, "second reconcile", fvOBSnap(t, a, fvUSCall), before)
	fvOBMatch(t, "second reconcile", a, v, fvUSCall)
}

// 2. The engine is down at expiry: the venue's fact wins on the first reconcile after the restart and the
// scheduled event later does not double count.
func TestLiveFakeVenueOptionBondEventLongCallExpiryDown(t *testing.T) {
	w, rt, v, a := fvUSStart(t, nil)
	fvOBOpenCall(t, rt, v, a)
	fvOBFeedTo(rt, 110)
	fvOBDown(rt, fvUSMS(t, "2030-06-14 16:30"))
	v.expire(fvUSCall, 110)
	rt, a = fvOBRestart(t, rt)
	fvOBReconcile(t, rt, a, "after restart")
	fvOBMatch(t, "after restart", a, v, fvUSCall)
	before := fvOBSnap(t, a, fvUSCall)
	// the clock moves on: the scheduled expiry (and later bars) must not book a second time
	fvBar(rt, fvUSStock, "2030-06-14 16:00", 110, nil)
	fvBar(rt, fvUSStock, "2030-06-17 10:00", 110, nil)
	fvOBReconcile(t, rt, a, "after the scheduled event")
	fvOBSame(t, "after the scheduled event", fvOBSnap(t, a, fvUSCall), before)
	fvOBMatch(t, "after the scheduled event", a, v, fvUSCall)
	_ = w
}

// 3a. Bond: buy, coupon and redemption while the engine runs.
func TestLiveFakeVenueOptionBondEventBondCouponRedeemRunning(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	fvOBOpenBond(t, rt, v, a)
	fvOBMatch(t, "after the buy", a, v, fvUSBond)
	v.coupon(fvUSBond, 0.02)
	fvBar(rt, fvUSBond, "2030-05-15 10:00", 99.5, nil)
	fvOBReconcile(t, rt, a, "after the coupon")
	fvOBMatch(t, "after the coupon", a, v, fvUSBond)
	fvBar(rt, fvUSBond, "2030-11-14 15:00", 100, nil)
	v.redeem(fvUSBond)
	fvBar(rt, fvUSBond, "2030-11-15 10:00", 100, nil)
	fvEventually(t, "the bond to leave the ledger", func() bool { return fvOBSnap(t, a, fvUSBond).steps[fvUSBond] == 0 })
	fvOBReconcile(t, rt, a, "after redemption")
	fvOBMatch(t, "after redemption", a, v, fvUSBond)
	before := fvOBSnap(t, a, fvUSBond)
	fvOBReconcile(t, rt, a, "again")
	fvOBSame(t, "second reconcile", fvOBSnap(t, a, fvUSBond), before)
}

// 3b. Bond redeemed at par while the engine is down: explained from the venue's cash, no freeze.
func TestLiveFakeVenueOptionBondEventBondRedeemDown(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	fvOBOpenBond(t, rt, v, a)
	v.coupon(fvUSBond, 0.02)
	fvBar(rt, fvUSBond, "2030-05-15 10:00", 99.5, nil)
	fvBar(rt, fvUSBond, "2030-11-14 15:00", 100, nil)
	fvOBDown(rt, fvUSMS(t, "2030-11-16 10:00"))
	v.redeem(fvUSBond)
	rt, a = fvOBRestart(t, rt)
	fvOBReconcile(t, rt, a, "after restart")
	fvOBMatch(t, "after restart", a, v, fvUSBond)
	before := fvOBSnap(t, a, fvUSBond)
	fvBar(rt, fvUSStock, "2030-11-17 10:00", 110, nil)
	fvOBReconcile(t, rt, a, "after the scheduled redemption")
	fvOBSame(t, "after the scheduled redemption", fvOBSnap(t, a, fvUSBond), before)
}

// 3c. A coupon paid while the engine is down: the venue's fact is explained from its cash on the first reconcile
// after the restart (no freeze), and the scheduled coupon of the clock does not book a second time.
func TestLiveFakeVenueOptionBondEventBondCouponDown(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	fvOBOpenBond(t, rt, v, a)
	fvBar(rt, fvUSStock, "2030-04-01 10:00", 104, nil)
	fvOBDown(rt, fvUSMS(t, "2030-05-16 10:00"))
	paid := v.coupon(fvUSBond, 0.02)
	if paid != 2_000 {
		t.Fatalf("coupon paid %v", paid)
	}
	rt, a = fvOBRestart(t, rt)
	fvOBReconcile(t, rt, a, "after restart")
	fvOBMatch(t, "coupon explained", a, v, fvUSBond)
	before := fvOBSnap(t, a, fvUSBond)
	fvBar(rt, fvUSStock, "2030-05-17 10:00", 104, nil)
	fvBar(rt, fvUSStock, "2030-05-18 10:00", 104, nil)
	fvOBReconcile(t, rt, a, "after the scheduled coupon")
	fvOBSame(t, "after the scheduled coupon", fvOBSnap(t, a, fvUSBond), before)
}

// 3d. An early exercise (American) or assignment is not explained from a snapshot: the reconciliation freezes with
// the typed cash mismatch instead of booking a guess.
func TestLiveFakeVenueOptionBondEventEarlyExerciseFreezes(t *testing.T) {
	_, rt, v, a := fvUSStart(t, func(p *fvUSProfile) { p.american = true })
	fvOBOpenCall(t, rt, v, a)
	fvBar(rt, fvUSStock, "2030-04-01 10:00", 112, nil)
	if !v.exercise(fvUSCall, 112, 2) {
		t.Fatal("exercise refused")
	}
	err := a.borrow.Reconcile("after the exercise", rt.w.nowMS())
	if err == nil || !errors.Is(err, store.ErrReconciliationCashMismatch) && !errors.Is(err, store.ErrReconciliationPositionMismatch) {
		t.Fatalf("an unexplained exercise must be a typed mismatch, got %v", err)
	}
}

// 4. Restart matrix: after the open fill and after each event the restarted runtime holds the same state.
func TestLiveFakeVenueOptionBondEventRestartMatrix(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	syms := []string{fvUSCall, fvUSBond}
	fvOBOpenCall(t, rt, v, a)
	fvOBReconcile(t, rt, a, "before the bond")
	fvOBRoundAccrued(t, rt, v, "2030-03-01 13:00", 50_000)
	fvOpenSide(t, rt, fvUSBond, "2030-03-01 12:00", "2030-03-01 13:00", 99.5, false, 50_000)
	fvEventually(t, "the bond order", func() bool { return len(v.createsOf(fvUSBond)) == 1 })
	fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, fvUSBond) == 50_000 })
	check := func(what string) {
		t.Helper()
		fvOBReconcile(t, rt, a, what)
		before := fvOBSnap(t, a, syms...)
		fvOBMatch(t, what+" (before restart)", a, v, syms...)
		rt, a = fvOBRestart(t, rt)
		fvOBReconcile(t, rt, a, what+" restart")
		fvOBSame(t, what+" (after restart)", fvOBSnap(t, a, syms...), before)
	}
	check("after the open fills")
	v.coupon(fvUSBond, 0.02)
	fvBar(rt, fvUSBond, "2030-05-15 10:00", 99.5, nil)
	check("after the coupon")
	fvOBFeedTo(rt, 110)
	v.expire(fvUSCall, 110)
	fvBar(rt, fvUSStock, "2030-06-14 16:00", 110, nil)
	fvEventually(t, "the call to leave the ledger", func() bool { return fvOBSnap(t, a, fvUSCall).steps[fvUSCall] == 0 })
	check("after the expiry")
	fvBar(rt, fvUSBond, "2030-11-14 15:00", 100, nil)
	v.redeem(fvUSBond)
	fvBar(rt, fvUSBond, "2030-11-15 10:00", 100, nil)
	fvEventually(t, "the bond to leave the ledger", func() bool { return fvOBSnap(t, a, fvUSBond).steps[fvUSBond] == 0 })
	check("after the redemption")
}
