package biz

// The back-test scenarios of scenario_option_bond_test.go replayed on a live Store account over the fake venue: the
// same contracts, premiums, fees and settlements, with the venue as the second book the ledger must equal to the
// cent. See live_fake_venue_optbond_harness_test.go.

import (
	"testing"
	"time"

	"github.com/banbox/banbot/execution"
)

// fvOBOpenShortCall writes 1 call at 2.00 (underlying 100): premium 200.00, commission 1.00 + SEC fee 0.01.
func fvOBOpenShortCall(t *testing.T, rt *fvRuntime, v *fvVenue, a *fvAccountRT) {
	t.Helper()
	fvBar(rt, fvUSStock, fvOBOpenAt, 100, nil)
	fvOpenSide(t, rt, fvUSCall, fvOBOpenAt, fvOBNextAt, 2, true, 1)
	fvEventually(t, "the short call order", func() bool { return len(v.createsOf(fvUSCall)) == 1 })
	fvEventually(t, "the short call in the ledger", func() bool { return fvOBSnap(t, a, fvUSCall).steps[fvUSCall] == -1 })
	fvCashNear(t, "cash after the premium", fvOBSnap(t, a, fvUSCall).cash, 100_000+200-1.01)
}

// A long call that expires out of the money: the premium and the commission are lost, nothing else moves.
func TestLiveFakeVenueOptionBondScenarioLongCallExpiresWorthless(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	fvOBOpenCall(t, rt, v, a)
	fvOBFeedTo(rt, 95)
	if got := v.expire(fvUSCall, 95); got != 0 {
		t.Fatalf("venue credit %v", got)
	}
	fvBar(rt, fvUSStock, "2030-06-14 16:00", 95, nil)
	fvEventually(t, "the call to leave the ledger", func() bool { return fvOBSnap(t, a, fvUSCall).steps[fvUSCall] == 0 })
	fvCashNear(t, "ledger cash", fvOBSnap(t, a, fvUSCall).cash, 100_000-701.30)
	fvOBReconcile(t, rt, a, "after expiry")
	fvOBMatch(t, "after expiry", a, v, fvUSCall)
}

// A written call that expires in the money: the writer pays the intrinsic value out of the premium.
func TestLiveFakeVenueOptionBondScenarioShortCallExpiresInTheMoney(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	fvOBOpenShortCall(t, rt, v, a)
	fvOBFeedTo(rt, 108)
	if got := v.expire(fvUSCall, 108); got != -800 {
		t.Fatalf("venue debit %v", got)
	}
	fvBar(rt, fvUSStock, "2030-06-14 16:00", 108, nil)
	fvEventually(t, "the call to leave the ledger", func() bool { return fvOBSnap(t, a, fvUSCall).steps[fvUSCall] == 0 })
	fvCashNear(t, "ledger cash", fvOBSnap(t, a, fvUSCall).cash, 100_000+200-1.01-800)
	fvOBReconcile(t, rt, a, "after expiry")
	fvOBMatch(t, "after expiry", a, v, fvUSCall)
	if m := v.optionMargin(); m != 0 {
		t.Fatalf("margin after expiry: %v", m)
	}
}

// A physically delivered call, the venue delivers the shares at the strike. The venue's fact (shares and cash) is
// explained from its snapshot at the reconcile; the scheduled safety net of the clock does not book a second time.
func TestLiveFakeVenueOptionBondScenarioPhysicalDelivery(t *testing.T) {
	for _, down := range []bool{false, true} {
		name := "running"
		if down {
			name = "down"
		}
		t.Run(name, func(t *testing.T) {
			_, rt, v, a := fvUSStart(t, func(p *fvUSProfile) { p.physical = true })
			fvOBOpenCall(t, rt, v, a)
			fvOBFeedTo(rt, 110)
			if down {
				fvOBDown(rt, fvUSMS(t, "2030-06-14 16:30"))
			}
			v.expire(fvUSCall, 110)
			if down {
				rt, a = fvOBRestart(t, rt)
			}
			fvOBReconcile(t, rt, a, "after the delivery")
			fvOBMatch(t, "after the delivery", a, v, fvUSCall, fvUSStock)
			fvCashNear(t, "venue cash", v.cashNow(), 100_000-701.30-20_000)
			before := fvOBSnap(t, a, fvUSCall, fvUSStock)
			fvBar(rt, fvUSStock, "2030-06-14 16:00", 110, nil)
			fvBar(rt, fvUSStock, "2030-06-17 10:00", 110, nil)
			fvOBReconcile(t, rt, a, "after the scheduled event")
			fvOBSame(t, "after the scheduled event", fvOBSnap(t, a, fvUSCall, fvUSStock), before)
			rt, a = fvOBRestart(t, rt)
			fvOBReconcile(t, rt, a, "after restart")
			fvOBSame(t, "after restart", fvOBSnap(t, a, fvUSCall, fvUSStock), before)
		})
	}
}

// A physically delivered call that expires worthless.
func TestLiveFakeVenueOptionBondScenarioPhysicalWorthless(t *testing.T) {
	_, rt, v, a := fvUSStart(t, func(p *fvUSProfile) { p.physical = true })
	fvOBOpenCall(t, rt, v, a)
	fvOBFeedTo(rt, 95)
	v.expire(fvUSCall, 95)
	fvOBReconcile(t, rt, a, "after expiry")
	fvOBMatch(t, "after expiry", a, v, fvUSCall, fvUSStock)
	fvCashNear(t, "ledger cash", fvOBSnap(t, a, fvUSCall).cash, 100_000-701.30)
}

// The engine is down before the expiry and the venue delivers while it is down: the first reconcile after the
// restart explains the delivery (or the worthless expiry) from the venue's snapshot, and the clock's scheduled
// exercise does not book a second time.
func TestLiveFakeVenueOptionBondScenarioPhysicalDownBeforeExpiry(t *testing.T) {
	for _, tc := range []struct {
		name   string
		fixing float64
		cash   float64
		shares int64
	}{{"delivered", 110, 100_000 - 701.30 - 20_000, 200}, {"worthless", 95, 100_000 - 701.30, 0}} {
		for _, autoClose := range []bool{false, true} {
			name := tc.name + "/exercise"
			if autoClose {
				name = tc.name + "/auto_close"
			}
			t.Run(name, func(t *testing.T) {
				_, rt, v, a := fvUSStart(t, func(p *fvUSProfile) { p.physical, p.autoClose = true, autoClose })
				fvOBOpenCall(t, rt, v, a)
				fvBar(rt, fvUSStock, "2030-06-13 15:00", 104, nil)
				fvBar(rt, fvUSCall, "2030-06-13 15:00", 3.5, nil)
				fvOBDown(rt, fvUSMS(t, "2030-06-14 16:30"))
				v.expire(fvUSCall, tc.fixing)
				rt, a = fvOBRestart(t, rt)
				fvOBReconcile(t, rt, a, "after restart")
				fvOBMatch(t, "after restart", a, v, fvUSCall, fvUSStock)
				st := fvOBSnap(t, a, fvUSCall, fvUSStock)
				fvCashNear(t, "ledger cash", st.cash, tc.cash)
				if st.steps[fvUSStock] != tc.shares || st.steps[fvUSCall] != 0 {
					t.Fatalf("ledger positions %v, want %d shares", st.steps, tc.shares)
				}
				fvBar(rt, fvUSStock, fvOBExpiryAt, tc.fixing, nil)
				fvBar(rt, fvUSStock, "2030-06-17 10:00", tc.fixing, nil)
				fvOBReconcile(t, rt, a, "after the scheduled event")
				fvOBSame(t, "after the scheduled event", fvOBSnap(t, a, fvUSCall, fvUSStock), st)
			})
		}
	}
}

// A rule set without an option margin model refuses to write an option (typed no_margin_model) and nothing reaches
// the venue; buying the same option is not gated.
func TestLiveFakeVenueOptionBondScenarioShortCallNeedsAMarginModel(t *testing.T) {
	_, rt, v, a := fvUSStart(t, func(p *fvUSProfile) {
		p.optionOverride = "{margin: {mode: rate, rate: 1, option: {rate: 0, floor: 0}}}"
	})
	fvBar(rt, fvUSStock, fvOBOpenAt, 100, nil)
	fvOpenSide(t, rt, fvUSCall, fvOBOpenAt, fvOBNextAt, 2, true, 1)
	// the typed rejection reaches the strategy with the next bar after the Hub dropped the entry: let the sender
	// finish (the simulated clock runs ahead of real time) before every further bar
	next, rejected := 0, false
	for ; next < 10 && !rejected; next++ {
		rt.account(fvUSAccount).mgr.FlushSends(5 * time.Second)
		fvBar(rt, fvUSCall, time.Date(2030, 3, 4, 10+next, 0, 0, 0, time.UTC).Format("2006-01-02 15:04"), 2, nil)
		for _, r := range fvRejections(rt) {
			rejected = rejected || r.Reason == execution.RejectNoMarginModel
		}
	}
	if !rejected {
		t.Fatalf("the short call was not rejected with %s: %+v", execution.RejectNoMarginModel, fvRejections(rt))
	}
	if n := len(v.createsOf(fvUSCall)); n != 0 {
		t.Fatalf("%d orders reached the venue", n)
	}
	// buying the same option is not gated by the margin model
	later := 10 + next + 2
	fvOpenSide(t, rt, fvUSCall, time.Date(2030, 3, 4, later, 0, 0, 0, time.UTC).Format("2006-01-02 15:04"), time.Date(2030, 3, 4, later+1, 0, 0, 0, time.UTC).Format("2006-01-02 15:04"), 3.5, false, 2)
	fvEventually(t, "the long call order", func() bool { return len(v.createsOf(fvUSCall)) == 1 })
	fvWaitSnapshot(t, a, func(s execution.AccountSnapshot) bool { return fvSteps(s, fvUSCall) == 2 })
}
