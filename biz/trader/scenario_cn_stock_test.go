package trader

import (
	"github.com/banbox/banbot/strat/engine"
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// The A-share scenarios run on the cn_stock profile (market/rule/profile/profiles/cn_stock.yml) in 2024:
//   - buys in lots of 100 shares, sales from the next trading day (T+1), no short selling;
//   - commission 0.025% with a CNY 5 minimum per order, both sides;
//   - stamp duty 0.05% (the rate from 2023-08-28), seller only;
//   - transfer fee 0.001% (the rate from 2022-04-29), both sides;
//   - every component rounded to the cent; sale proceeds settle on T+1 and may buy again the same day;
//   - a buy does not fill at the upper price limit (limit_up column of the bar).
//
// Bars are 1h bars of the Shanghai sessions (09:30-11:30, 13:00-15:00): 10:00, 13:00 and 14:00.
func scnAShare(t *testing.T) *scnEnv {
	cal := scnTemplateCalendar(t, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "600000", Asset: banexg.AssetStock, Kind: orm.KindSpot, Base: "600000", Quote: "CNY", Settle: "CNY",
			Multiplier: 1, Tick: 0.01, Lot: 100, CalendarID: "XSHG", TZ: "Asia/Shanghai", Rules: orm.InsRules{QtyStep: 1}}},
		Calendars: map[string]*calendar.Calendar{"XSHG": cal},
		TZ:        "Asia/Shanghai", TF: "1h", Base: "CNY", Wallet: map[string]float64{"CNY": 100_000},
	})
}

// Lot rounding, T+1, stamp duty on the sale only, minimum commission, T+1 cash settlement.
func TestScenarioAShareLotT1AndFees(t *testing.T) {
	env := scnAShare(t)
	const key = "600000 not_sellable"

	// A stake of CNY 10,550 at 10.00 is 1055 shares: the buy is rounded down to 1000 (lot 100).
	env.feedWith(scnBar{At: "2024-03-04 10:00", C: 10}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "buy", LegalCost: 10_550}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	// The order fills at the next bar (10.00).
	env.feed(scnBar{At: "2024-03-04 13:00", C: 10})
	if exp := env.Ledger().Exposure(1); exp.Long != 1000 || exp.LongSellable != 0 {
		t.Fatalf("after the buy: long=%v sellable=%v, want 1000 and 0", exp.Long, exp.LongSellable)
	}
	// One more bar of the same day passes; at its close the strategy asks to sell.
	env.feedWith(scnBar{At: "2024-03-04 14:00", C: 10}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "same_day"}); err != nil {
			t.Fatalf("close: %v", err.Short())
		}
	})
	od := env.oneOpen()
	scnExact(t, "bought quantity", od.Enter.Filled, 1000)
	scnExact(t, "buy price", od.Enter.Average, 10)
	// buy 1000 x 10.00 = 10,000.00: commission max(2.50, 5.00) = 5.00, no stamp duty, transfer 0.10
	scnFees(t, "buy fees", od.Ledger().EnterFees, "CNY", 5.00, 0, 0.10, 0, 0)
	scnCents(t, "buy fee", od.Enter.Fee, 5.10)
	avail, unsettled, _ := env.cash("CNY")
	scnCents(t, "cash after buy", avail, 100_000-10_000-5.10) // 89,994.90
	scnCents(t, "unsettled after buy", unsettled, 0)

	// T+1: the shares bought today are held but not sellable; the exit was refused with the typed code
	exp := env.Ledger().Exposure(1)
	scnExact(t, "long", exp.Long, 1000)
	scnExact(t, "sellable on the buy day", exp.LongSellable, 0)
	if od.Status >= ormo.InOutStatusFullExit || od.ExitTag != "" {
		t.Fatalf("same-day sale went through: status=%d exit tag=%q", od.Status, od.ExitTag)
	}
	if od.Reject() != "not_sellable" {
		t.Errorf("order rejection = %q, want not_sellable", od.Reject())
	}
	if got := env.mgr.RejectCounts()[key]; got != 1 {
		t.Errorf("RejectCounts[%q] = %d, want 1 (%v)", key, got, env.mgr.RejectCounts())
	}

	// Next trading day the shares are sellable; the sale fills at the following bar (10.40).
	env.feedWith(scnBar{At: "2024-03-05 10:00", C: 10.40}, func(s *strat.StratJob) {
		if exp := env.Ledger().Exposure(1); exp.LongSellable != 1000 {
			t.Errorf("sellable on T+1 = %v, want 1000", exp.LongSellable)
		}
		if err := engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "next_day"}); err != nil {
			t.Fatalf("close: %v", err.Short())
		}
	})
	env.feed(scnBar{At: "2024-03-05 13:00", C: 10.40})
	if n := len(env.OpenOrders()); n != 0 {
		t.Fatalf("open orders after the sale = %d", n)
	}
	if od.Status != ormo.InOutStatusFullExit || od.ExitTag != "next_day" {
		t.Fatalf("order status=%d exit tag=%q", od.Status, od.ExitTag)
	}
	scnExact(t, "sold quantity", od.Exit.Filled, 1000)
	scnExact(t, "sell price", od.Exit.Average, 10.40)
	// sell 1000 x 10.40 = 10,400.00: commission max(2.60, 5.00) = 5.00, stamp duty 10,400 x 0.05% = 5.20,
	// transfer 10,400 x 0.001% = 0.104 -> 0.10
	scnFees(t, "sell fees", od.Ledger().ExitFees, "CNY", 5.00, 5.20, 0.10, 0, 0)
	scnCents(t, "sell fee", od.Exit.Fee, 10.30)
	// realised: (10.40 - 10.00) x 1000 - 5.10 - 10.30 = 384.60
	scnCents(t, "realised profit", od.Profit, 384.60)
	// the proceeds 10,400 - 10.30 = 10,389.70 are unsettled until the next trading day
	avail, unsettled, _ = env.cash("CNY")
	scnCents(t, "settled cash on the sale day", avail, 89_994.90)
	scnCents(t, "unsettled proceeds", unsettled, 10_389.70)
	scnCents(t, "equity on the sale day", env.Equity(), 100_384.60)
	scnExact(t, "position after the sale", env.Ledger().Exposure(1).Long, 0)
	if got := env.mgr.RejectCounts()[key]; got != 1 {
		t.Errorf("RejectCounts[%q] = %d after the T+1 sale, want 1", key, got)
	}

	env.feed(scnBar{At: "2024-03-06 10:00", C: 10.40})
	avail, unsettled, _ = env.cash("CNY")
	scnCents(t, "settled cash on T+1", avail, 100_384.60)
	scnCents(t, "unsettled on T+1", unsettled, 0)
}

// The CNY 5 minimum commission is per order: when one order fills in parts the minimum is charged once.
//
// The bar matcher fills an order completely or not at all, so partial fills cannot be produced through the
// bar feed. This case drives the order manager's account ledger directly, the way bookEntry does, with two
// fills under the SAME order id (AccountLedger.FillEntry).
func TestScenarioAShareMinCommissionAcrossPartialFills(t *testing.T) {
	env := scnAShare(t)
	env.feed(scnBar{At: "2024-03-04 10:00", C: 10})
	l := env.mgr.Ledger()
	if l == nil || l != env.Ledger() {
		t.Fatal("the order manager and the wallet must share one ledger")
	}
	li, err := l.Instrument(1)
	if err != nil {
		t.Fatal(err)
	}
	at := env.ms("2024-03-04 10:30")

	// first part: 300 x 10.00 = 3,000.00. commission 0.75 -> the 5.00 minimum; transfer 0.03
	first, err := l.FillEntry(li, "order-1/in", true, 300, 10, 1, false, at)
	if err != nil {
		t.Fatal(err)
	}
	scnFees(t, "first part", first.Items, "CNY", 5.00, 0, 0.03, 0, 0)
	// second part: 700 x 10.00 = 7,000.00. The order's commission is max(2.50, 5.00) = 5.00, already paid:
	// 0.00 more. Its transfer fee is 0.10 in total: 0.07 more.
	second, err := l.FillEntry(li, "order-1/in", true, 700, 10, 1, false, at+60_000)
	if err != nil {
		t.Fatal(err)
	}
	scnFees(t, "second part", second.Items, "CNY", 0, 0, 0.07, 0, 0)
	// third part: 3,000 x 10.00 = 30,000.00 more. The order is now worth 40,000.00: commission 10.00 in total,
	// 5.00 more; transfer 0.40 in total, 0.30 more.
	third, err := l.FillEntry(li, "order-1/in", true, 3000, 10, 1, false, at+120_000)
	if err != nil {
		t.Fatal(err)
	}
	scnFees(t, "third part", third.Items, "CNY", 5.00, 0, 0.30, 0, 0)
	l.CloseOrder("order-1/in")
	avail, _, _ := env.cash("CNY")
	scnCents(t, "cash after the order", avail, 100_000-40_000-10.40) // 59,989.60

	// a NEW order pays its own minimum: 100 x 10.00 = 1,000.00, commission 5.00, transfer 0.01
	next, err := l.FillEntry(li, "order-2/in", true, 100, 10, 1, false, at+180_000)
	if err != nil {
		t.Fatal(err)
	}
	scnFees(t, "new order", next.Items, "CNY", 5.00, 0, 0.01, 0, 0)
	avail, _, _ = env.cash("CNY")
	scnCents(t, "cash after the second order", avail, 59_989.60-1_005.01) // 58,984.59
	scnExact(t, "position", env.Ledger().Exposure(1).Long, 4100)
}

// A buy limit order does not fill on a bar locked at the upper price limit; it stays working and fills when
// the lock is gone. Then a cash dividend (receivable at the ex time, cash at the pay time) and a 2-for-1
// split (quantity and average restated in the ledger and on the order record) on the held position.
func TestScenarioAShareLimitUpDividendSplit(t *testing.T) {
	env := scnAShare(t)
	env.feed(scnBar{At: "2024-03-06 10:00", C: 11})
	env.feedWith(scnBar{At: "2024-03-06 13:00", C: 11, Values: map[string]any{"limit_up": 11.0, "limit_down": 9.0}}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "limit", Limit: 11, Amount: 600}); err != nil {
			t.Fatalf("open: %v", err.Short())
		}
	})
	// the whole bar trades at the upper limit 11.00: a buy at 11.00 queues behind the lock, no fill
	env.feed(scnBar{At: "2024-03-06 14:00", C: 11, Values: map[string]any{"limit_up": 11.0, "limit_down": 9.0}})
	od := env.oneOpen()
	if od.Status != ormo.InOutStatusInit || od.Enter.Filled != 0 {
		t.Fatalf("limit buy filled on a limit-up bar: status=%d filled=%v", od.Status, od.Enter.Filled)
	}
	avail, _, _ := env.cash("CNY")
	scnCents(t, "cash while the order waits", avail, 100_000)
	scnExact(t, "position while the order waits", env.Ledger().Exposure(1).Long, 0)

	// next day the band is 9.90-12.10 and the bar trades at 11.00: the order fills
	env.feed(scnBar{At: "2024-03-07 10:00", C: 11, Values: map[string]any{"limit_up": 12.1, "limit_down": 9.9}})
	if od.Status != ormo.InOutStatusFullEnter {
		t.Fatalf("limit buy not filled after the lock: status=%d", od.Status)
	}
	scnExact(t, "filled", od.Enter.Filled, 600)
	scnExact(t, "fill price", od.Enter.Average, 11)
	// buy 600 x 11.00 = 6,600.00: commission max(1.65, 5.00) = 5.00, transfer 0.066 -> 0.07
	scnFees(t, "buy fees", od.Ledger().EnterFees, "CNY", 5.00, 0, 0.07, 0, 0)
	avail, _, _ = env.cash("CNY")
	scnCents(t, "cash after buy", avail, 100_000-6_600-5.07) // 93,394.93

	// cash dividend 0.50 per share, ex 2024-03-08, paid 2024-03-11
	sid := env.setup.Instruments[0].ID
	ex, pay := env.ms("2024-03-08 00:00"), env.ms("2024-03-11 00:00")
	env.deps.Strategies.ApplyAdjEvent(&orm.AdjEvent{Sid: sid, TimeMS: ex, Kind: orm.AdjEventCorpAction, PriceRatio: 1, ShareRatio: 1, LevelRatio: 1,
		Actions: []*orm.CorpAction{{Sid: sid, ExMS: ex, Type: "dividend", Cash: 0.5, PayMS: pay}}})
	env.feed(scnBar{At: "2024-03-07 13:00", C: 11})
	_, _, receivable := env.cash("CNY")
	scnCents(t, "receivable before the ex date", receivable, 0)
	env.feed(scnBar{At: "2024-03-08 10:00", C: 11})
	// ex date: 600 x 0.50 = 300.00 declared, not cash yet
	avail, _, receivable = env.cash("CNY")
	scnCents(t, "receivable on the ex date", receivable, 300)
	scnCents(t, "cash on the ex date", avail, 93_394.93)
	scnCents(t, "dividend attributed to the order", od.Ledger().Income, 300)
	// equity: cash 93,394.93 + receivable 300.00 + 600 x 11.00 = 100,294.93
	scnCents(t, "equity on the ex date", env.Equity(), 100_294.93)
	env.feed(scnBar{At: "2024-03-11 10:00", C: 11})
	avail, _, receivable = env.cash("CNY")
	scnCents(t, "receivable after the pay date", receivable, 0)
	scnCents(t, "cash after the pay date", avail, 93_694.93)

	// 2-for-1 split, ex 2024-03-12: 1200 shares at an average of 5.50, the cost 6,600.00 is unchanged
	ex = env.ms("2024-03-12 00:00")
	env.deps.Strategies.ApplyAdjEvent(&orm.AdjEvent{Sid: sid, TimeMS: ex, Kind: orm.AdjEventCorpAction, PriceRatio: 0.5, ShareRatio: 2, LevelRatio: 0.5,
		Actions: []*orm.CorpAction{{Sid: sid, ExMS: ex, Type: "split", Ratio: 2}}})
	env.feedWith(scnBar{At: "2024-03-12 10:00", C: 5.60}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "after_split"}); err != nil {
			t.Fatalf("close: %v", err.Short())
		}
	})
	exp := env.Ledger().Exposure(1)
	scnExact(t, "position after the split", exp.Long, 1200)
	scnExact(t, "sellable after the split", exp.LongSellable, 1200)
	pos := env.Ledger().Book().Position("1")
	scnCents(t, "position cost after the split", pos.Long.Cost.InexactFloat64(), 6_600)
	scnExact(t, "order quantity after the split", od.Enter.Filled, 1200)
	scnExact(t, "order amount after the split", od.Enter.Amount, 1200)
	scnExact(t, "order average after the split", od.Enter.Average, 5.5)
	avail, _, _ = env.cash("CNY")
	scnCents(t, "cash after the split", avail, 93_694.93)

	env.feed(scnBar{At: "2024-03-12 13:00", C: 5.60})
	if od.Status != ormo.InOutStatusFullExit {
		t.Fatalf("order not closed: status=%d reject=%q", od.Status, od.Reject())
	}
	scnExact(t, "sold quantity", od.Exit.Filled, 1200)
	// sell 1200 x 5.60 = 6,720.00: commission max(1.68, 5.00) = 5.00, stamp duty 3.36, transfer 0.0672 -> 0.07
	scnFees(t, "sell fees", od.Ledger().ExitFees, "CNY", 5.00, 3.36, 0.07, 0, 0)
	// profit: 6,720.00 - 6,600.00 + dividend 300.00 - 5.07 - 8.43 = 406.50
	scnCents(t, "profit", od.Profit, 406.50)
	scnCents(t, "final equity", env.Equity(), 100_406.50)
	avail, unsettled, _ := env.cash("CNY")
	scnCents(t, "final cash", avail+unsettled, 100_406.50)
}
