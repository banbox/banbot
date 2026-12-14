package trader

import (
	"github.com/banbox/banbot/strat/engine"
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
)

// China futures on the cn_future profile (market/rule/profile/profiles/cn_future.yml): hedge position mode with open / close
// flags, daily mark-to-market at the settlement price, margin as a rate of the contract value. The instrument
// carries the facts its exchange reports, which replace the profile's fallbacks:
//   - multiplier 10, margin rate 10% (Instrument.MarginRate);
//   - cover rule close_today: positions opened in the current trading day are closed with their own flag;
//   - commission per lot: CNY 3 to open, CNY 3 to close a position of an earlier day, CNY 6 to close today's.
//
// The calendar has a night session 21:00-23:00 that belongs to the NEXT trading day, and day sessions
// 09:00-10:15, 10:30-11:30, 13:30-15:00. Bars are 1h bars.
func scnCNFuture(t *testing.T) *scnEnv {
	cal := scnTemplateCalendar(t, "Asia/Shanghai",
		calendar.Template{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
		calendar.Template{Kind: calendar.KindRegular, Start: 9 * 60, End: 10*60 + 15},
		calendar.Template{Kind: calendar.KindRegular, Start: 10*60 + 30, End: 11*60 + 30},
		calendar.Template{Kind: calendar.KindRegular, Start: 13*60 + 30, End: 15 * 60})
	return newScenario(t, scnSetup{
		Instruments: []*orm.Instrument{{Symbol: "ag2412", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Product: "ag", Base: "ag", Quote: "CNY", Settle: "CNY",
			Multiplier: 10, Tick: 1, Lot: 1, MinQty: 1, MarginRate: 0.1, CalendarID: "SHFE", TZ: "Asia/Shanghai",
			Rules: orm.InsRules{QtyStep: 1, Cover: "close_today"},
			Fees: orm.InsFees{Source: rule.SourceAccount, Items: []rule.SpecFee{
				{Type: rule.FeeCommission, Basis: "contract", Rate: 3, CloseToday: rule.RateOf(6)}}}}},
		Calendars: map[string]*calendar.Calendar{"SHFE": cal},
		TZ:        "Asia/Shanghai", TF: "1h", Market: banexg.MarketLinear, Base: "CNY", Wallet: map[string]float64{"CNY": 1_000_000},
	})
}

func scnOrderByTag(t *testing.T, env *scnEnv, tag string) *ormo.InOutOrder {
	t.Helper()
	for _, od := range append(env.OpenOrders(), env.history()...) {
		if od.EnterTag == tag {
			return od
		}
	}
	// an order rejected before it filled is not kept in the history: the strategy saw it in OnOrderChange
	for _, c := range env.changes {
		if c.od.EnterTag == tag {
			return c.od
		}
	}
	t.Fatalf("no order with enter tag %q", tag)
	return nil
}

func TestScenarioCNFutureCloseTodayYesterdayAndDailyMark(t *testing.T) {
	env := scnCNFuture(t)
	l := env.Ledger()

	// two orders so that one is closed the day it was opened and the other the next trading day
	env.feedWith(scnBar{At: "2024-03-04 09:00", C: 5000}, func(s *strat.StratJob) {
		for _, od := range []struct {
			tag  string
			lots float64
		}{{"A", 1}, {"B", 2}} {
			if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: od.tag, Amount: od.lots}); err != nil {
				t.Fatalf("open %s: %v", od.tag, err.Short())
			}
		}
	})
	// both fill at 5000 on the 10:00 bar
	env.feed(scnBar{At: "2024-03-04 10:00", C: 5000})
	a, b := scnOrderByTag(t, env, "A"), scnOrderByTag(t, env, "B")
	scnExact(t, "A filled", a.Enter.Filled, 1)
	scnExact(t, "B filled", b.Enter.Filled, 2)
	// open fee: 3 per lot
	scnFees(t, "A open fees", a.Ledger().EnterFees, "CNY", 3, 0, 0, 0, 0)
	scnFees(t, "B open fees", b.Ledger().EnterFees, "CNY", 6, 0, 0, 0, 0)
	exp := l.Exposure(1)
	scnExact(t, "long today after open", exp.LongToday, 3)
	scnExact(t, "long yesterday after open", exp.LongYesterday, 0)
	// margined: the contract value 3 x 10 x 5000 = 150,000 is not paid, only the fees 9.00 leave the cash;
	// initial margin 10% x 150,000 = 15,000.00
	avail, _, _ := env.cash("CNY")
	scnCents(t, "cash after open", avail, 1_000_000-9)
	bal := l.Balances()["CNY"]
	scnCents(t, "margin after open", bal.Margin, 15_000)
	scnCents(t, "free after open", bal.Free, 1_000_000-9-15_000)

	// the strategy closes A the same day: the request of the 13:00 bar fills on the 14:00 bar at 5020 as
	// close-today, 6 per lot. The day's settlement price is 5010.
	env.feedWith(scnBar{At: "2024-03-04 13:00", C: 5000}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "today", EnterTag: "A"}); err != nil {
			t.Fatalf("close A: %v", err.Short())
		}
	})
	env.feed(scnBar{At: "2024-03-04 14:00", C: 5020, Values: map[string]any{"settle": 5010.0}})
	if a.Status != ormo.InOutStatusFullExit {
		t.Fatalf("A not closed: status=%d reject=%q", a.Status, a.Reject())
	}
	scnFees(t, "A close-today fees", a.Ledger().ExitFees, "CNY", 6, 0, 0, 0, 0)
	if legs := a.Ledger().Legs; len(legs) != 2 || legs[0].Offset != "open" || legs[1].Offset != "close_today" {
		t.Errorf("A legs = %+v, want open then close_today", legs)
	}
	// A: (5020 - 5000) x 10 x 1 = 200.00 less 3.00 + 6.00 = 191.00
	scnCents(t, "A profit", a.Profit, 191)
	avail, _, _ = env.cash("CNY")
	scnCents(t, "cash after A", avail, 1_000_000-9+200-6) // 1,000,185.00
	exp = l.Exposure(1)
	scnExact(t, "long today after A", exp.LongToday, 2)
	scnExact(t, "long yesterday after A", exp.LongYesterday, 0)
	if day := l.Book().TradingDay("SHFE"); day != 20240304 {
		t.Errorf("trading day during the day session = %d, want 20240304", day)
	}

	// 21:00 the same evening is the night session of trading day 2024-03-05. Before it the ledger marks the
	// day to market at the settlement price 5010 (not the close 5020): B gains (5010 - 5000) x 10 x 2 = 200.00
	// in cash and its cost basis becomes 5010; then the day rolls and today's position becomes yesterday's.
	env.feedWith(scnBar{At: "2024-03-04 21:00", C: 5030}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitExit(&strat.ExitReq{Tag: "yesterday", EnterTag: "B"}); err != nil {
			t.Fatalf("close B: %v", err.Short())
		}
	})
	if day := l.Book().TradingDay("SHFE"); day != 20240305 {
		t.Errorf("trading day in the night session = %d, want 20240305", day)
	}
	exp = l.Exposure(1)
	scnExact(t, "long today after the roll", exp.LongToday, 0)
	scnExact(t, "long yesterday after the roll", exp.LongYesterday, 2)
	avail, _, _ = env.cash("CNY")
	scnCents(t, "cash after the daily mark", avail, 1_000_185+200) // 1,000,385.00
	pos := l.Book().Position("1")
	scnCents(t, "cost basis after the daily mark", pos.Long.Cost.InexactFloat64(), 2*10*5010)
	// equity at the 21:00 close 5030: cash 1,000,385.00 + (5030 - 5010) x 10 x 2 = 1,000,785.00
	scnCents(t, "equity in the night session", env.Equity(), 1_000_785)
	// margin follows the mark: 10% x 2 x 10 x 5030 = 10,060.00
	scnCents(t, "margin in the night session", l.Balances()["CNY"].Margin, 10_060)

	// B closes at 5030 on the 22:00 bar as close-yesterday: 3 per lot
	env.feedWith(scnBar{At: "2024-03-04 22:00", C: 5030}, func(s *strat.StratJob) {
		if err := engine.Of(s).SubmitEnter(&strat.EnterReq{Tag: "C", Amount: 1}); err != nil {
			t.Fatalf("open C: %v", err.Short())
		}
	})
	if b.Status != ormo.InOutStatusFullExit {
		t.Fatalf("B not closed: status=%d reject=%q", b.Status, b.Reject())
	}
	scnFees(t, "B close-yesterday fees", b.Ledger().ExitFees, "CNY", 6, 0, 0, 0, 0)
	if legs := b.Ledger().Legs; len(legs) != 2 || legs[1].Offset != "close_yesterday" {
		t.Errorf("B legs = %+v, want open then close_yesterday", legs)
	}
	// B: (5030 - 5000) x 10 x 2 = 600.00 (200.00 of it paid by the daily mark) less 6.00 + 6.00 = 588.00
	scnCents(t, "B profit", b.Profit, 588)
	avail, _, _ = env.cash("CNY")
	scnCents(t, "cash after B", avail, 1_000_385+400-6) // 1,000,779.00 = 1,000,000 + 191 + 588
	scnExact(t, "flat after B", l.Exposure(1).Long, 0)

	// C opens 1 lot at 5030 in the day session of 2024-03-05; that day's bars carry no settlement price, so the
	// day is marked at its last close 5050: (5050 - 5030) x 10 = 200.00
	env.feed(scnBar{At: "2024-03-05 09:00", C: 5030})
	c := scnOrderByTag(t, env, "C")
	scnExact(t, "C filled", c.Enter.Filled, 1)
	scnExact(t, "long today C", l.Exposure(1).LongToday, 1)
	env.feed(scnBar{At: "2024-03-05 14:00", C: 5050})
	avail, _, _ = env.cash("CNY")
	scnCents(t, "cash before the second mark", avail, 1_000_779-3)
	env.feed(scnBar{At: "2024-03-05 21:00", C: 5060})
	if day := l.Book().TradingDay("SHFE"); day != 20240306 {
		t.Errorf("trading day = %d, want 20240306", day)
	}
	avail, _, _ = env.cash("CNY")
	scnCents(t, "cash after the second mark", avail, 1_000_779-3+200) // 1,000,976.00
	scnExact(t, "C is yesterday's position", l.Exposure(1).LongYesterday, 1)
	// equity at 5060: 1,000,976.00 + (5060 - 5050) x 10 = 1,001,076.00
	scnCents(t, "final equity", env.Equity(), 1_001_076)
}
