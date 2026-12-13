package trader

import (
	"math"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

// wantClosed asserts the round-trip record of a position the ledger closed: fully exited with the tag, at the
// price, and gone from the open orders.
func wantClosed(t *testing.T, env *scnEnv, od *ormo.InOutOrder, tag string, price float64) {
	t.Helper()
	if od.Status != ormo.InOutStatusFullExit || od.ExitTag != tag {
		t.Fatalf("order after the settlement: status=%d tag=%q, want full exit with %q", od.Status, od.ExitTag, tag)
	}
	if od.Exit == nil || math.Abs(od.Exit.Average-price) > 1e-9 || math.Abs(od.Exit.Price-price) > 1e-9 {
		t.Fatalf("exit price = %+v, want %v", od.Exit, price)
	}
	if open := env.OpenOrders(); len(open) != 0 {
		t.Fatalf("%d orders stay open after the ledger closed the position", len(open))
	}
}

func scnLongCall(t *testing.T, delivery string, amount float64) (*scnEnv, *ormo.InOutOrder) {
	env := scnOptions(t, "C", 100, delivery)
	opt := env.setup.Instruments[1]
	env.feed(scnBar{Sym: 0, At: "2024-06-12 10:00", C: 104})
	env.feed(scnBar{Sym: 1, At: "2024-06-12 10:00", C: 3.5})
	od, err := env.mgr.EnterOrder(opt, "1h", &strat.EnterReq{Tag: "long_call", StratName: scnStrat, Amount: amount})
	if err != nil || od == nil {
		t.Fatalf("enter: od=%v err=%v", od, err)
	}
	env.feed(scnBar{Sym: 1, At: "2024-06-12 11:00", C: 3.5})
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("not filled: status=%d reject=%q", od.Status, od.Reject())
	}
	return env, od
}

// A cash-settled option expiring in the money closes its record at the intrinsic value per share (not at the
// underlying's price the event carries), out of the money at zero.
func TestScenarioOptionExpiryClosesTheOrderAtTheIntrinsicValue(t *testing.T) {
	for _, tc := range []struct {
		name    string
		fixing  float64
		payoff  float64
		pnlSign float64
	}{{"in the money", 110, 10, 1}, {"out of the money", 95, 0, -1}} {
		t.Run(tc.name, func(t *testing.T) {
			env, od := scnLongCall(t, "cash", 2)
			env.feed(scnBar{Sym: 0, At: "2024-06-14 15:00", C: tc.fixing})
			env.feed(scnBar{Sym: 1, At: "2024-06-14 15:00", C: 3.5})
			env.feed(scnBar{Sym: 0, At: "2024-06-17 10:00", C: tc.fixing})
			wantClosed(t, env, od, core.ExitTagExpiry, tc.payoff)
			if od.Profit*tc.pnlSign <= 0 {
				t.Fatalf("profit = %v", od.Profit)
			}
		})
	}
}

// A physically delivered option the ledger closes before delivery (policy auto_close) ends its record at the last
// option price.
func TestScenarioOptionPhysicalAutoCloseClosesTheOrder(t *testing.T) {
	env, od := scnLongCall(t, "physical", 1)
	env.feed(scnBar{Sym: 1, At: "2024-06-14 15:00", C: 11})
	env.feed(scnBar{Sym: 0, At: "2024-06-14 15:00", C: 110})
	env.feed(scnBar{Sym: 0, At: "2024-06-17 10:00", C: 110})
	wantClosed(t, env, od, core.ExitTagExpiry, 11)
}

// An exercise event moves the option into the underlying position: the option's record is closed at the
// intrinsic value with the exercise tag.
func TestScenarioOptionExerciseClosesTheOrder(t *testing.T) {
	env, od := scnLongCall(t, "physical", 1)
	li := env.Ledger().Insts[int32(od.Sid)]
	ev := execution.BookEvent{ID: "exercise:" + li.Id, Kind: execution.EventExercise, Instrument: li.Id, AtMS: env.ms("2024-06-14 16:00"),
		Price: dnum.NewFromFloat(110)}
	env.mgr.OnLedgerEvent(ev, execution.EventResult{})
	wantClosed(t, env, od, core.ExitTagExercise, 10)
}

// A bond's redemption closes the record at the redemption price (per 100 of face).
func TestScenarioBondRedemptionClosesTheOrder(t *testing.T) {
	env := scnBond(t)
	bond := env.setup.Instruments[0]
	env.feed(scnBar{At: "2024-03-01 10:00", C: 99.5})
	od, err := env.mgr.EnterOrder(bond, "1h", &strat.EnterReq{Tag: "carry", StratName: scnStrat, Amount: 100_000})
	if err != nil || od == nil {
		t.Fatalf("enter: od=%v err=%v", od, err)
	}
	env.feed(scnBar{At: "2024-03-01 11:00", C: 99.5})
	env.feed(scnBar{At: "2024-08-16 10:00", C: 100})
	scnExact(t, "position after maturity", env.Ledger().Exposure(1).Long, 0)
	wantClosed(t, env, od, core.ExitTagRedeem, 100)
}
