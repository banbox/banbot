package venue

import (
	"errors"
	"testing"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
)

// An A-share through the whole paper path, rule profile cn_stock: strategy plan -> Hub account admission (lot, T+1)
// -> simulated venue guarded by the market state of the closed bars (SettleHost.ObserveBar -> SetMarketState ->
// GuardFill: auction, lunch break, suspension, price-limit lock) -> fill with the rule set's fees -> ledger. The
// same GuardFill decides the backtest's fills (TestPaperAndBacktestAgreeOnMarketGuards); what this test adds is
// the account around it, on both stores. The venue is the in-process simulated venue: a real broker adapter
// (tiger is the only registered A-share order venue) is not part of it.
//
// Hand-computed: 1,000 shares at 10.00 on Monday: commission max(2.50, 5) = 5.00, transfer 0.001% x 10,000 =
// 0.10 (rate from 2022-04-29) -> 5.10; cash 989,994.90. Sold on Tuesday at 10.40 = 10,400.00: commission 5.00,
// stamp duty 0.05% = 5.20 (rate from 2023-08-28), transfer 0.104 -> 0.10 -> 10.30; cash 1,000,384.60, fees 15.40.
func TestPaperAShareEndToEndGuards(t *testing.T) {
	eachBackend(t, func(t *testing.T, memory bool) {
		inst := bookInstrument(t, "sh", "cn_stock", rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"}, 2,
			func(is *ledger.InstrumentSpec) { is.Calendar = "XSHG" })
		cal := emitterCalendar(t, "Asia/Shanghai",
			calendar.Template{Kind: calendar.KindOpenAuc, Start: 9*60 + 15, End: 9*60 + 25},
			calendar.Template{Kind: calendar.KindRegular, Start: 9*60 + 30, End: 11*60 + 30},
			calendar.Template{Kind: calendar.KindRegular, Start: 13 * 60, End: 15 * 60})
		a := ruleService(t, memory, inst)
		loc, err := time.LoadLocation("Asia/Shanghai")
		if err != nil {
			t.Fatal(err)
		}
		at := func(s string) int64 {
			v, err := time.ParseInLocation("2006-01-02 15:04", s, loc)
			if err != nil {
				t.Fatal(err)
			}
			return v.UnixMilli()
		}
		host := accountpkg.NewSettleHost([]accountpkg.SettleUnit{{Symbol: "600000", Instrument: inst}},
			func(string) (*calendar.Calendar, bool) { return cal, true }, a.borrow,
			func(ev ledger.BookEvent) error { _, err := a.borrow.ApplyBookEvent(ev); return err })
		// bar delivers one closed bar row to the paper venue's market state, as the strategy process does
		bar := func(end string, values map[string]any) {
			t.Helper()
			if err := host.ObserveBar(t.Context(), "600000", at(end), values); err != nil {
				t.Fatalf("bar %s: %v", end, err)
			}
		}
		row := func(close, up, down float64, extra ...string) map[string]any {
			v := map[string]any{"close": close, "limit_up": up, "limit_down": down}
			if len(extra) > 0 {
				v["status"] = extra[0]
			}
			return v
		}
		long := func() (today, yesterday int64, fees string) {
			a.view(func(b *ledger.Book) {
				p := b.Position(inst.ID)
				today, yesterday, fees = p.Long.Today, p.Long.Yesterday, p.Fees.String()
			})
			return
		}
		// notFilled sends the target and asserts that the venue took no fill: the account's cash and holdings stay
		notFilled := func(name string, steps int64, price string) {
			t.Helper()
			orders, err := a.target("a", inst, steps, price)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if len(orders) != 1 {
				t.Fatalf("%s: %d venue orders", name, len(orders))
			}
			a.venue.mu.Lock()
			rejected := !a.venue.orders[orders[0].ID].Open()
			a.venue.mu.Unlock()
			if !rejected {
				t.Fatalf("%s: the order is still working", name)
			}
		}
		rejection := func(name string, steps int64, price, code string) {
			t.Helper()
			var rej *ledger.OrderRejection
			if _, err := a.target("a", inst, steps, price); !errors.As(err, &rej) || rej.Code != code {
				t.Fatalf("%s: %v, want rejection %s", name, err, code)
			}
		}

		// Monday 2024-03-04. Opening call auction: a market order is not filled by the auction.
		bar("2024-03-04 09:20", row(10, 11, 9))
		if st := marketOf(a.venue, inst.ID); st.Session != calendar.KindOpenAuc || st.OutOfSession || st.LimitUp != 11 || st.LimitDown != 9 {
			t.Fatalf("auction state %+v", st)
		}
		notFilled("auction", 1000, "10")
		a.settled("1000000")
		// lunch break
		bar("2024-03-04 12:00", row(10, 11, 9))
		if st := marketOf(a.venue, inst.ID); !st.OutOfSession {
			t.Fatalf("lunch state %+v", st)
		}
		notFilled("lunch break", 1000, "10")
		a.settled("1000000")
		// continuous trading, but the share is suspended
		bar("2024-03-04 10:00", row(10, 11, 9, "suspended"))
		notFilled("suspended", 1000, "10")
		a.settled("1000000")
		// locked at the upper limit: a buy at the limit is not filled
		bar("2024-03-04 10:01", row(10, 10, 9))
		notFilled("limit-up lock", 1000, "10")
		a.settled("1000000")
		if today, yesterday, _ := long(); today != 0 || yesterday != 0 {
			t.Fatalf("a refused order opened %d/%d", today, yesterday)
		}

		// the band opens: admission first (100-share lots), then the fill with the rule set's fees
		bar("2024-03-04 10:02", row(10, 11, 9))
		rejection("odd lot", 250, "10", "below_lot")
		orders, err := a.target("a", inst, 1000, "10")
		if err != nil || len(orders) != 1 || orders[0].Offset != rule.OffsetNone {
			t.Fatal(orders, err)
		}
		a.settled("989994.90") // 1,000,000 - 10,000 - 5.00 commission - 0.10 transfer
		if today, yesterday, fees := long(); today != 1000 || yesterday != 0 || fees != "5.1" {
			t.Fatalf("after the buy: today %d yesterday %d fees %s", today, yesterday, fees)
		}
		// T+1: the shares bought today cannot be sold today
		rejection("same-day sell", 0, "10", "not_sellable")
		a.settled("989994.90")

		// Tuesday 2024-03-05: the trading day rolls (the lock is released), a sell at the lower limit is not filled
		bar("2024-03-05 09:31", row(9, 11, 9))
		if today, yesterday, _ := long(); today != 0 || yesterday != 1000 {
			t.Fatalf("after the day roll: today %d yesterday %d", today, yesterday)
		}
		notFilled("limit-down lock", 0, "9")
		a.settled("989994.90")
		bar("2024-03-05 09:32", row(10.4, 11.44, 9.36))
		if _, err := a.target("a", inst, 0, "10.4"); err != nil {
			t.Fatal(err)
		}
		a.settled("1000384.60") // + 10,400 - 5.00 commission - 5.20 stamp duty - 0.10 transfer
		if today, yesterday, fees := long(); today != 0 || yesterday != 0 || fees != "15.4" {
			t.Fatalf("after the sell: today %d yesterday %d fees %s", today, yesterday, fees)
		}
	})
}
