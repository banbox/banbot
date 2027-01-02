package trader

// One-way (netting) instruments: an order against the position first reduces it and only the excess opens new
// exposure that must be paid. All scenarios: 1,000 USDT, leverage 1, flat price 100, so 1 unit holds 100 of margin.

import (
	"math"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg"
)

type netEnv struct {
	*scnEnv
	hour    int
	hedge   bool
	peak    float64 // highest margin / equity seen after a bar
	rejects int
}

func newNetting(t *testing.T, hedgeOff bool) *netEnv {
	env := &netEnv{scnEnv: newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "BTC/USDT:USDT", Asset: banexg.AssetCrypto, Kind: orm.KindPerp, Base: "BTC", Quote: "USDT", Settle: "USDT",
			Multiplier: 1, Tick: 0.1, Lot: 0.001, MinQty: 0.001, Fractional: true, Maker: 0.0002, Taker: 0.0005, MaxLeverage: 20,
			Rules: orm.InsRules{QtyStep: 0.001, MinNotional: 5}}},
		TF: "1h", Market: banexg.MarketLinear, Base: "USDT", Wallet: map[string]float64{"USDT": 1_000}, Leverage: 1,
	}), hedge: hedgeOff}
	env.bar(100, nil)
	return env
}

// bar feeds the next flat bar at price; do runs at its close and its orders fill on the following bar.
func (e *netEnv) bar(price float64, do func(s *strat.StratJob)) {
	e.t.Helper()
	at := e.ms("2024-03-05 00:00") + int64(e.hour)*e.tfMS
	e.hour++
	e.feedWith(scnBar{At: timeAt(at), C: price}, func(s *strat.StratJob) {
		s.Strat.HedgeOff = e.hedge
		if do != nil {
			do(s)
		}
	})
	if margin := e.Ledger().Balances()["USDT"].Margin; margin > 0 {
		e.peak = math.Max(e.peak, margin/e.Equity())
	}
}

// trade sends a market entry of qty and fills it.
func (e *netEnv) trade(price float64, short bool, qty float64) {
	e.t.Helper()
	tag := "long"
	if short {
		tag = "short"
	}
	e.bar(price, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: tag, Short: short, Amount: qty}); err != nil {
			e.t.Fatalf("enter: %v", err.Short())
		}
	})
	e.bar(price, nil)
}

// net is the ledger position, positive long.
func (e *netEnv) net() float64 {
	pos := e.Ledger().Exposure(e.setup.Instruments[0].ID)
	return pos.Long - pos.Short
}

// sides is the filled quantity of the open round trips.
func (e *netEnv) sides() (long, short float64) {
	for _, od := range e.OpenOrders() {
		if od.Short {
			short += od.Enter.Filled
		} else {
			long += od.Enter.Filled
		}
	}
	return
}

func nearTo(t *testing.T, name string, got, want, tol float64) {
	t.Helper()
	if math.Abs(got-want) > tol {
		t.Errorf("%s = %v, want %v", name, got, want)
	}
}

func TestNettingHedgeOffReversalWithoutFreeMargin(t *testing.T) {
	e := newNetting(t, true)
	e.trade(100, false, 9.9)
	nearTo(t, "long", e.net(), 9.9, 1e-9)
	start := len(e.changes)
	e.trade(100, true, 9.9)
	nearTo(t, "reversed", e.net(), -9.9, 1e-9)
	od := e.oneOpen()
	if !od.Short || od.Reject() != "" {
		t.Fatalf("want the short alone: short=%v reject=%q", od.Short, od.Reject())
	}
	closed := e.history()
	if len(closed) != 1 || closed[0].ExitTag != core.ExitTagHedgeOff || closed[0].Exit.Filled != 9.9 || closed[0].Exit.Fee <= 0 {
		t.Fatalf("the long must be closed by the reversal with its own fee: %+v", closed)
	}
	// the strategy hears of the entry, then of the close it caused, once each
	var kinds []int
	for _, c := range e.changes[start:] {
		if c.kind == strat.OdChgEnterFill || c.kind == strat.OdChgExitFill {
			kinds = append(kinds, c.kind)
		}
	}
	if len(kinds) != 2 || kinds[0] != strat.OdChgEnterFill || kinds[1] != strat.OdChgExitFill {
		t.Fatalf("notifications = %v", kinds)
	}
	// fees of the three fills (0.05% of 990) are the whole loss
	nearTo(t, "equity", e.Equity(), 1_000-3*0.495, 1e-6)
}

func TestNettingHedgeOffReversalLargerThanPosition(t *testing.T) {
	e := newNetting(t, true)
	e.trade(100, false, 5)
	e.trade(100, true, 8)
	nearTo(t, "affordable excess", e.net(), -8, 1e-9)
	// closed first, then 15 units are asked with funds for just under 10: cut to what equity covers
	e.trade(100, false, 15)
	if got := e.net(); got < 9.9 || got > e.Equity()/100 {
		t.Fatalf("reversal must be cut to the equity: net=%v equity=%v", got, e.Equity())
	}
	if od := e.oneOpen(); od.Short {
		t.Fatal("only the new long may stay open")
	}
	if e.peak > 1.0001 {
		t.Fatalf("over-exposure: margin/equity %v", e.peak)
	}
}

func TestNettingRepeatedReversalsKeepLeverage(t *testing.T) {
	e := newNetting(t, true)
	for i := range 30 {
		e.trade(100, i%2 == 1, 9.9)
		if n := len(e.OpenOrders()); n != 1 {
			t.Fatalf("round %d: open orders = %d", i, n)
		}
	}
	// an over-margined account (price up 30% against the short) still reverses, down to what it can pay
	e.trade(100, true, 9)
	e.trade(130, false, 9)
	if got := e.net(); got <= 0 || got*130 > e.Equity()+1e-6 {
		t.Fatalf("flip after a loss: net=%v equity=%v", got, e.Equity())
	}
	// no equity left to open anything: the reversing order still removes the old position
	e.bar(1, nil)
	e.trade(1, true, 9)
	if long, _ := e.sides(); long != 0 || e.net() > 0 {
		t.Fatalf("the long must be gone: long=%v net=%v", long, e.net())
	}
}

func TestNettingPartialReduceNeedsNoFunds(t *testing.T) {
	e := newNetting(t, false)
	e.trade(100, false, 9.9)
	e.trade(100, true, 3)
	nearTo(t, "net after partial reduce", e.net(), 6.9, 1e-9)
	nearTo(t, "margin released", e.Ledger().Balances()["USDT"].Margin, 690, 1e-6)
	e.trade(100, true, 6.9)
	nearTo(t, "flat", e.net(), 0, 1e-9)
	// without HedgeOff the three round trips stay open: the long one again may only be what equity covers once
	// the shorts are closed
	e.trade(100, false, 9)
	nearTo(t, "no stacking beyond the equity", e.net(), 0, 1e-9)
}

func TestNettingReversalWithoutHedgeOff(t *testing.T) {
	e := newNetting(t, false)
	e.trade(100, false, 9)
	e.trade(100, true, 15)
	long, short := e.sides()
	if long != 9 || short < 9 || short*100 > e.Equity()+1e-6 {
		t.Fatalf("reversal larger than the position: long=%v short=%v equity=%v", long, short, e.Equity())
	}
	// closing the long leg of the two leaves the short alone, which was checked against the funds at entry
	e.bar(100, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "close", Dirt: core.OdDirtLong}); err != nil {
			t.Fatalf("exit: %v", err.Short())
		}
	})
	e.bar(100, nil)
	nearTo(t, "net after closing the long", e.net(), -short, 1e-9)
	// the close's own fee is not covered by any margin
	if e.peak > 1.001 {
		t.Fatalf("over-exposure after a virtual close: margin/equity %v", e.peak)
	}
}

func TestNettingRepeatedOppositeEntriesDoNotStack(t *testing.T) {
	e := newNetting(t, false)
	for i := range 16 {
		e.trade(100, i%2 == 1, 4)
	}
	long, short := e.sides()
	if long*100 > e.Equity()+1e-6 || short*100 > e.Equity()+1e-6 {
		t.Fatalf("round trips beyond the equity: long=%v short=%v equity=%v", long, short, e.Equity())
	}
	for _, od := range e.OpenOrders() {
		if od.Status != ormo.InOutStatusFullEnter {
			t.Fatalf("stuck order %v status %v", od.Key(), od.Status)
		}
	}
}

// A waiting reducing order freezes no margin (bt_reserve_pending_margin).
func TestNettingPendingReducingEntryFits(t *testing.T) {
	e := newNetting(t, false)
	e.trade(100, false, 9.9)
	sid := int64(e.setup.Instruments[0].ID)
	waiting := func(short bool, qty float64) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{Sid: sid, Short: short, Leverage: 1, Status: ormo.InOutStatusInit},
			Enter: &ormo.ExOrder{Amount: qty, Price: 100, OrderType: banexg.OdTypeLimit}}
	}
	for _, c := range []struct {
		short bool
		qty   float64
		fits  bool
	}{{true, 9.9, true}, {false, 1, false}, {true, 30, false}} {
		if fits, need, funds := e.Ledger().PendingEntryFits(waiting(c.short, c.qty), e.OpenOrders()); fits != c.fits {
			t.Errorf("short=%v qty=%v: fits=%v need=%v funds=%v", c.short, c.qty, fits, need, funds)
		}
	}
}

func timeAt(ms int64) string { return time.UnixMilli(ms).UTC().Format("2006-01-02 15:04") }
