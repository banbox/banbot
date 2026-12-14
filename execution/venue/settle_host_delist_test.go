package venue

import (
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
)

// A delisting time set on the host cashes the open holding out at the last observed close when the clock passes
// it, exactly once; before the time nothing happens.
func TestSettleHostDelistCashesOutTheHolding(t *testing.T) {
	inst := bookInstrument(t, "sh", "cn_stock", rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"}, 2,
		func(is *ledger.InstrumentSpec) { is.Calendar = "XSHG" })
	f := newBookFixture(t, "CNY", inst)
	f.deposit("CNY", "100000")
	cal := emitterStockCalendar(t)
	var delists int
	host := NewSettleHost([]BanexgInstrument{{Symbol: "600000", Instrument: inst}}, func(string) (*calendar.Calendar, bool) { return cal, true }, nil,
		func(ev ledger.BookEvent) error {
			res, err := f.b.Apply(ev)
			if err != nil {
				return err
			}
			if res.Applied && ev.Kind == ledger.EventDelist {
				delists++
			}
			return nil
		})
	loc, _ := time.LoadLocation("Asia/Shanghai")
	at := func(s string) int64 {
		v, err := time.ParseInLocation("2006-01-02 15:04", s, loc)
		if err != nil {
			t.Fatal(err)
		}
		return v.UnixMilli()
	}
	host.SetDelist("OTHER", at("2024-03-06 15:00")) // untracked: ignored
	host.SetDelist("600000", 0)                     // no time: ignored
	if err := host.ObserveBar(t.Context(), "600000", at("2024-03-04 11:00"), map[string]any{"close": 10.0}); err != nil {
		t.Fatal(err)
	}
	f.fill("o1", "sh", ledger.Buy, rule.OffsetNone, "1000", "10")
	host.SetDelist("600000", at("2024-03-06 15:00"))
	if err := host.ObserveBar(t.Context(), "600000", at("2024-03-05 11:00"), map[string]any{"close": 12.0}); err != nil {
		t.Fatal(err)
	}
	if got := f.b.Position("sh").Long.Total(); got != 1000 || delists != 0 {
		t.Fatalf("before the delisting: position %d, delist events %d", got, delists)
	}
	cash := f.b.Cash("CNY").Available
	for i := 0; i < 2; i++ { // a later bar and a later tick: still one event
		if err := host.ObserveBar(t.Context(), "600000", at("2024-03-07 11:00"), map[string]any{"close": 12.0}); err != nil {
			t.Fatal(err)
		}
	}
	if got := f.b.Position("sh").Long.Total(); got != 0 || delists != 1 {
		t.Fatalf("after the delisting: position %d, delist events %d", got, delists)
	}
	wantDec(t, "cash-out proceeds at the last close", f.b.Cash("CNY").Available.Sub(cash), "12000")
}

// The terms of a bond or an option on the descriptor reach the emitter, which schedules the coupons and the
// expiry from them.
func TestSettleHostTracksBondAndOptionTerms(t *testing.T) {
	inst := bookInstrument(t, "bd", "cn_stock", rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"}, 2,
		func(is *ledger.InstrumentSpec) { is.Calendar = "XSHG" })
	inst.Bond = &ledger.BondTerms{Face: 100, Coupon: 0.04, Freq: 2, IssueMS: 1, MaturityMS: 2}
	inst.Option = &ledger.EuropeanOption{}
	cal := emitterStockCalendar(t)
	host := NewSettleHost([]BanexgInstrument{{Symbol: "600000", Instrument: inst}}, func(string) (*calendar.Calendar, bool) { return cal, true }, nil,
		func(ledger.BookEvent) error { return nil })
	si := host.Emitter().Insts["bd"]
	if si == nil || si.Bond != inst.Bond || si.Option != inst.Option {
		t.Fatalf("tracked terms = %+v", si)
	}
}
