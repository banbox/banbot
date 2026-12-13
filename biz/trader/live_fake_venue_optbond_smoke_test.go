package trader

import (
	"github.com/banbox/banbot/strat/engine"
	"math"
	"strings"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/strat"
)

// fvUSStart builds the US world with its prices and starts the runtime.
func fvUSStart(t *testing.T, tune func(*fvUSProfile)) (*fvWorld, *fvRuntime, *fvVenue, *fvAccountRT) {
	t.Helper()
	w := newFVUSWorld(t, []fvAccountSpec{fvUSSpec()})
	if tune != nil {
		tune(w.us)
	}
	w.fvUSDeclare()
	w.setPrice(fvUSStock, 104)
	w.setPrice(fvUSCall, 3.5)
	w.setPrice(fvUSPut, 1.2)
	w.setPrice(fvUSBond, 99.5)
	rt := w.start()
	t.Cleanup(rt.Stop)
	return w, rt, w.venues[fvUSBroker], rt.account(fvUSAccount)
}

func fvCashNear(t *testing.T, name string, got, want float64) {
	t.Helper()
	if math.Abs(got-want) > 0.005 {
		t.Errorf("%s = %.4f, want %.2f", name, got, want)
	}
}

// fvOpenSide opens (or shorts) amount of the instrument on its own bar and flushes with the next bar.
func fvOpenSide(t *testing.T, rt *fvRuntime, symbol, at, next string, price float64, short bool, amount float64) {
	t.Helper()
	fvBar(rt, symbol, at, price, func(job *strat.StratJob) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "optbond", Amount: amount, Short: short}); err != nil {
			t.Fatalf("open %s: %v", symbol, err.Short())
		}
	})
	fvBar(rt, symbol, next, price, nil)
}

func TestLiveFakeVenueOptionBondLongCall(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	fvBar(rt, fvUSStock, "2030-03-01 10:00", 104, nil)
	fvOpenSide(t, rt, fvUSCall, "2030-03-01 10:00", "2030-03-01 11:00", 3.5, false, 2)
	fvEventually(t, "the broker to receive the call order", func() bool { return len(v.createsOf(fvUSCall)) == 1 })
	if got := v.createsOf(fvUSCall)[0]; got.Side != "buy" || got.Amount != 2 {
		t.Fatalf("venue received %+v", got)
	}
	// 2 x 100 x 3.50 = 700.00 premium + 1.30 commission
	fvCashNear(t, "venue cash", v.cashNow(), 100_000-701.30)
	if v.position(fvUSCall) != 2 {
		t.Fatalf("venue position = %v", v.position(fvUSCall))
	}
	rows, _ := v.FetchPositions(nil, nil)
	if len(rows) != 1 || rows[0].Symbol != fvUSCall || rows[0].Contracts != 2 {
		t.Fatalf("venue positions: %+v", rows)
	}
	snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, fvUSCall) == 2 })
	fvCashNear(t, "ledger cash", snap.AccountSettledCash.InexactFloat64(), 100_000-701.30)
}

func TestLiveFakeVenueOptionBondShortCall(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	fvBar(rt, fvUSStock, "2030-03-01 10:00", 100, nil)
	fvOpenSide(t, rt, fvUSCall, "2030-03-01 10:00", "2030-03-01 11:00", 2, true, 1)
	// the us_stock profile has a margin model: the order is accepted, not rejected with no_margin_model
	for _, od := range fvOpenOrders(rt, fvUSAccount) {
		if strings.Contains(od.Reject(), "no_margin_model") {
			t.Fatalf("short call rejected: %s", od.Reject())
		}
	}
	fvEventually(t, "the broker to receive the short call", func() bool { return len(v.createsOf(fvUSCall)) == 1 })
	// sold 1 x 100 x 2.00 = 200.00, commission 1.00 + SEC fee 0.01
	fvCashNear(t, "venue cash", v.cashNow(), 100_000+200-1.01)
	if v.position(fvUSCall) != -1 {
		t.Fatalf("venue position = %v", v.position(fvUSCall))
	}
	// margin: (2 + max(0.2 x 100 - 0, 0.1 x 100)) x 100 = 2,200 on the fake venue (underlying at the money)
	fvCashNear(t, "venue margin", v.optionMargin(), 2_200)
	bal, _ := v.FetchBalance(nil)
	fvCashNear(t, "venue used", bal.Used["USD"], 2_200)
	snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, fvUSCall) == -1 })
	fvCashNear(t, "ledger cash", snap.AccountSettledCash.InexactFloat64(), 100_000+200-1.01)
}

func TestLiveFakeVenueOptionBondBuyBond(t *testing.T) {
	_, rt, v, a := fvUSStart(t, nil)
	fvOpenSide(t, rt, fvUSBond, "2030-03-01 10:00", "2030-03-01 11:00", 99.5, false, 100_000)
	fvEventually(t, "the broker to receive the bond order", func() bool { return len(v.createsOf(fvUSBond)) == 1 })
	terms := fvUSBondTerms(t)
	per, err := terms.AccruedPerUnit(fvSettleDayMS(fvUSMS(t, "2030-03-01 11:00"), rt.w.loc))
	if err != nil {
		t.Fatal(err)
	}
	// clean 99,500.00 + accrued to T+1 + commission max(5, 1.99)
	fvCashNear(t, "venue cash", v.cashNow(), 100_000-99_500-per*100_000-5)
	if v.position(fvUSBond) != 100_000 {
		t.Fatalf("venue position = %v", v.position(fvUSBond))
	}
	snap := fvWaitSnapshot(t, a, func(s ledger.AccountSnapshot) bool { return fvSteps(s, fvUSBond) == 100_000 })
	fvCashNear(t, "ledger cash", snap.AccountSettledCash.InexactFloat64(), 100_000-99_500-per*100_000-5)
}
