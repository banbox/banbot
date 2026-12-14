package venue

import (
	"context"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

// A perpetual held through one funding settlement is charged the same cash by the backtest path (the settlement
// emitter booking into a ledger.Book) and by the paper path (the same BookEvent applied to the paper venue and the
// account ledger together). A repeated delivery of the event is absorbed.
func TestPaperFundingMatchesBacktest(t *testing.T) {
	spec := rule.Spec{Symbol: "BTC/USDT:USDT", Asset: "crypto", Kind: rule.KindPerp, Base: "BTC", Quote: "USDT",
		Settle: "USDT", Multiplier: 1, QtyStep: 0.001, Tick: 0.1}
	inst := bookInstrument(t, "btc", "crypto", spec, 8, func(is *ledger.InstrumentSpec) { is.Calendar = "24x7" })
	const atMS, rate, mark = int64(1709596800000), 0.0001, 51000.0

	// backtest path
	x := newEmitterFixture(t, "USDT", "UTC", inst)
	x.f.deposit("USDT", "100000")
	x.e.Track(ledger.SettleInstrument{ID: "btc", CalendarID: "24x7", Rules: inst.Rules})
	x.advance("2024-03-04 00:00")
	x.f.fill("o1", "btc", ledger.Buy, rule.OffsetOpen, "2", "50000")
	before := x.f.b.Cash("USDT").Available
	x.e.ObserveFunding("btc", x.ms("2024-03-05 00:00"), rate, mark)
	x.advance("2024-03-05 00:00")
	backtest := x.f.b.Cash("USDT").Available.Sub(before)
	wantDec(t, "backtest funding", backtest, "-10.2")

	// paper path
	a := ruleServiceIn(t, true, "USDT", nil, inst)
	if _, err := a.target("a", inst, 2000, "50000"); err != nil {
		t.Fatal(err)
	}
	snap, err := a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	cash := snap.AccountSettledCash
	ev := ledger.BookEvent{ID: ledger.FundingEventID(inst.ID, atMS), Kind: ledger.EventFunding, AtMS: atMS, Instrument: inst.ID,
		Rate: dnum.NewFromFloat(rate), Price: dnum.NewFromFloat(mark)}
	a.event(ev)
	if applied, err := a.borrow.ApplyBookEvent(ev); err != nil || applied {
		t.Fatalf("a repeated funding event must be absorbed: applied=%v err=%v", applied, err)
	}
	snap, err = a.borrow.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	paper := snap.AccountSettledCash.Sub(cash)
	if !paper.Equal(backtest) {
		t.Fatalf("paper funding %s, backtest funding %s", paper, backtest)
	}
	a.settled(snap.AccountSettledCash.String()) // venue cash and ledger still reconcile
}
