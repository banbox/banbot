package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func TestFundingApproxCost055(t *testing.T) {
	const day = int64(86400000)
	// 10%/y on 1000 notional for 36.5 days = 10
	if got := orders.FundingApproxCost(1000, 10, 365*day/10); math.Abs(got-10) > 1e-9 {
		t.Fatalf("cost %v", got)
	}
	if orders.FundingApproxCost(1000, 0, day) != 0 || orders.FundingApproxCost(0, 10, day) != 0 || orders.FundingApproxCost(1000, 10, 0) != 0 {
		t.Fatal("zero inputs must cost nothing")
	}
}

// approxFundingRoundTrip holds 10 units entered at 100 for ten days on a flat price and closes them. The
// instrument charges a 0.1% taker fee, so that funding and fees can be told apart.
func approxFundingRoundTrip(t *testing.T, ins *orm.Instrument, short bool, apr float64, legacy bool) (*ormo.InOutOrder, *ledgerRig) {
	t.Helper()
	const day = int64(86400000)
	ins.Taker, ins.Maker = 0.001, 0.001
	rig := newLedgerRigForTest(t, &config.Config{BTFundingApr: apr, BTLegacyApproxFunding: legacy, Leverage: 2}, ins)
	enterMS := rig.deps.Clock.TimeMS()
	od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "hold", Short: short, Amount: 10})
	od.EnterAt = enterMS
	rig.at(enterMS+10*day, ins, 100)
	rig.close(t, ins, 100, od)
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("order not closed: status=%d", od.Status)
	}
	return od, rig
}

// The constant-rate funding approximation (bt_funding_apr) is booked to the ledger as cash and attributed to
// the order's ledger terms: it is part of the order's profit and is not added to the exit fee.
func TestAddApproxFunding055(t *testing.T) {
	const fee = 1.0 // 0.1% of the 1000 notional, on each leg
	check := func(name string, od *ormo.InOutOrder, rig *ledgerRig, wantFunding float64, wantMode string) {
		t.Helper()
		ledger := od.Ledger()
		if ledger == nil {
			t.Fatalf("%s: order has no ledger terms", name)
		}
		// OrderLedger.Funding is what the order received; the "funding" info is what it paid
		if math.Abs(ledger.Funding-wantFunding) > 1e-9 || math.Abs(od.GetInfoFloat64("funding")+wantFunding) > 1e-9 {
			t.Fatalf("%s: ledger funding=%v info=%v, want %v and %v", name, ledger.Funding, od.GetInfoFloat64("funding"), wantFunding, -wantFunding)
		}
		if math.Abs(od.Exit.Fee-fee) > 1e-9 || math.Abs(od.Exit.FeeQuote-fee) > 1e-9 || math.Abs(ledger.ExitFees.Total()-fee) > 1e-9 {
			t.Fatalf("%s: exit fee=%v feeQuote=%v items=%+v, want the %v commission only", name, od.Exit.Fee, od.Exit.FeeQuote, ledger.ExitFees, fee)
		}
		if got := od.GetInfoString("funding_mode"); got != wantMode {
			t.Fatalf("%s: funding_mode=%q, want %q", name, got, wantMode)
		}
		if want := wantFunding - 2*fee; math.Abs(od.Profit-want) > 1e-9 {
			t.Fatalf("%s: profit=%v, want funding less fees = %v", name, od.Profit, want)
		}
		if got := rig.cash(ledger.Currency); math.Abs(got-(10_000+od.Profit)) > 1e-9 {
			t.Fatalf("%s: cash=%v, want initial + profit = %v", name, got, 10_000+od.Profit)
		}
	}
	perp := func() *orm.Instrument { return ledgerInsForTest(1, "APX/USDT:USDT", orm.KindPerp) }

	// 1000 * 36.5% * 10/365 = 10: the long pays it, the short receives it
	long, rig := approxFundingRoundTrip(t, perp(), false, 36.5, false)
	check("long", long, rig, -10, "approx")
	sh, rig := approxFundingRoundTrip(t, perp(), true, 36.5, false)
	check("short", sh, rig, 10, "approx")
	// a negative rate reverses the direction
	neg, rig := approxFundingRoundTrip(t, perp(), false, -36.5, false)
	check("long negative apr", neg, rig, 10, "approx")

	// bt_legacy_approx_funding charges longs under a positive rate only
	legacyLong, rig := approxFundingRoundTrip(t, perp(), false, 36.5, true)
	check("legacy long", legacyLong, rig, -10, "approx")
	legacyShort, rig := approxFundingRoundTrip(t, perp(), true, 36.5, true)
	check("legacy short", legacyShort, rig, 0, "")
	// no rate, or an instrument without funding (fully paid): nothing is charged
	off, rig := approxFundingRoundTrip(t, perp(), false, 0, false)
	check("apr off", off, rig, 0, "")
	spot, rig := approxFundingRoundTrip(t, ledgerInsForTest(2, "APX/USDT", orm.KindSpot), false, 36.5, false)
	check("spot", spot, rig, 0, "")
}

// An inverse perpetual is funded like a linear one, on its notional in the settlement (base) currency:
// 10 contracts of 100 USD at price 100 are worth 10 coins, so 36.5% for ten days is 0.1 coin.
func TestApproxFundingInverseContract(t *testing.T) {
	const day = int64(86400000)
	for _, short := range []bool{false, true} {
		ins := ledgerInsForTest(1, "APX/USD:APX", orm.KindPerp)
		ins.Inverse, ins.Multiplier = true, 100
		rig := newLedgerRigForTest(t, &config.Config{BTFundingApr: 36.5, Leverage: 2, BaseCurrency: "APX",
			WalletAmounts: map[string]float64{"APX": 100}}, ins)
		enterMS := rig.deps.Clock.TimeMS()
		od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "hold", Short: short, Amount: 10})
		od.EnterAt = enterMS
		rig.at(enterMS+10*day, ins, 100)
		rig.close(t, ins, 100, od)
		want := -0.1
		if short {
			want = 0.1
		}
		ledger := od.Ledger()
		if ledger == nil || !ledger.Inverse || ledger.Currency != "APX" || math.Abs(ledger.Funding-want) > 1e-9 {
			t.Fatalf("short=%v: ledger terms = %+v, want inverse APX funding %v", short, ledger, want)
		}
		if math.Abs(od.Profit-want) > 1e-9 || math.Abs(rig.cash("APX")-(100+want)) > 1e-9 {
			t.Fatalf("short=%v: profit=%v cash=%v, want %v and %v", short, od.Profit, rig.cash("APX"), want, 100+want)
		}
	}
}

// The approximate funding of a symbol without funding data accrues while the order is held (at the 8h settlement
// grid of real perpetual funding): the equity and the order's ledger carry it before the exit, and the total booked at
// the exit equals the single charge of the whole holding period.
func TestApproxFundingAccruesWhileHeld(t *testing.T) {
	const day = int64(86400000)
	for _, short := range []bool{false, true} {
		sign := -1.0 // the long pays
		if short {
			sign = 1.0
		}
		ins := ledgerInsForTest(1, "APX/USDT:USDT", orm.KindPerp)
		ins.Taker, ins.Maker = 0.001, 0.001
		rig := newLedgerRigForTest(t, &config.Config{BTFundingApr: 36.5, Leverage: 2}, ins)
		t0 := (rig.deps.Clock.TimeMS()/day + 1) * day // a UTC day start
		rig.at(t0, ins, 100)
		od := rig.Open(t, ins, 100, &strat.EnterReq{Tag: "hold", Short: short, Amount: 10})
		od.EnterAt = t0
		before := rig.cash("USDT")
		for k := int64(0); k < 5; k++ {
			if err := rig.bar(ins, "1h", t0+k*day, day, 100, 100, 100, 100); err != nil {
				t.Fatal(err)
			}
			// 1000 notional x 36.5%/y = 1 per day: after bar k, k+1 days are accrued, not yet booked at the exit
			wantFunding := sign * float64(k+1)
			if l := od.Ledger(); l == nil || math.Abs(l.Funding-wantFunding) > 1e-9 {
				t.Fatalf("short=%v after day %d: order funding=%+v, want %v accrued", short, k+1, l, wantFunding)
			}
			if got := rig.cash("USDT") - before; math.Abs(got-wantFunding) > 1e-9 {
				t.Fatalf("short=%v after day %d: cash moved %v, want the accrued %v", short, k+1, got, wantFunding)
			}
			if od.Status == ormo.InOutStatusFullExit {
				t.Fatal("the order must stay open")
			}
		}
		rig.at(t0+10*day, ins, 100)
		rig.close(t, ins, 100, od)
		l := od.Ledger()
		if od.Status != ormo.InOutStatusFullExit || l == nil || math.Abs(l.Funding-sign*10) > 1e-9 {
			t.Fatalf("short=%v: status=%d ledger=%+v, want the same 10 days of funding as one charge at the exit", short, od.Status, l)
		}
		if want := sign*10 - 2; math.Abs(od.Profit-want) > 1e-9 || math.Abs(rig.cash("USDT")-(10_000+od.Profit)) > 1e-9 {
			t.Fatalf("short=%v: profit=%v cash=%v, want profit %v", short, od.Profit, rig.cash("USDT"), want)
		}
	}
}
