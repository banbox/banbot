package venue

import (
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/rule"
)

// ScheduleCorpActions is the push feed of ex-date events of an embedded (live, dry-run) account: the dividend is
// declared at the ex time, paid at the pay time exactly once, and a split restates the holding at its ex time.
func TestSettleHostCorpActionsReachTheBook(t *testing.T) {
	inst := bookInstrument(t, "sh", "cn_stock", rule.Spec{Symbol: "600000", Asset: "stock", Kind: rule.KindSpot, Quote: "CNY", Settle: "CNY"}, 2,
		func(is *ledger.InstrumentSpec) { is.Calendar = "XSHG" })
	f := newBookFixture(t, "CNY", inst)
	f.deposit("CNY", "100000")
	cal := emitterStockCalendar(t)
	var kinds []ledger.EventKind
	host := NewSettleHost([]BanexgInstrument{{Symbol: "600000", Instrument: inst}}, func(string) (*calendar.Calendar, bool) { return cal, true }, nil,
		func(ev ledger.BookEvent) error {
			res, err := f.b.Apply(ev)
			if err != nil {
				return err
			}
			if res.Applied { // a repeated identity is absorbed by the book
				kinds = append(kinds, ev.Kind)
			}
			return nil
		})
	if host.Tracked() != 1 {
		t.Fatalf("tracked = %d", host.Tracked())
	}
	loc, _ := time.LoadLocation("Asia/Shanghai")
	at := func(s string) int64 {
		v, err := time.ParseInLocation("2006-01-02 15:04", s, loc)
		if err != nil {
			t.Fatal(err)
		}
		return v.UnixMilli()
	}
	if err := host.ObserveBar(t.Context(), "600000", at("2024-03-04 11:00"), map[string]any{"close": 10.0}); err != nil {
		t.Fatal(err)
	}
	f.fill("o1", "sh", ledger.Buy, rule.OffsetNone, "1000", "10")
	var lastSeen float64
	for i := 0; i < 2; i++ { // the same event twice: identities make it harmless
		host.ScheduleCorpActions("600000", func(id string, last float64) []ledger.CorpAction {
			lastSeen = last
			return []ledger.CorpAction{
				{ExMS: at("2024-03-08 00:00"), Type: ledger.CorpDividend, Cash: 0.5, PayMS: at("2024-03-11 00:00")},
				{ExMS: at("2024-03-12 00:00"), Type: ledger.CorpSplit, Ratio: 2},
			}
		})
	}
	host.ScheduleCorpActions("OTHER", func(string, float64) []ledger.CorpAction { t.Fatal("untracked symbol was offered"); return nil })
	if lastSeen != 10 {
		t.Fatalf("last close offered = %v, want 10", lastSeen)
	}
	cash := f.b.Cash("CNY")
	if err := host.ObserveBar(t.Context(), "600000", at("2024-03-08 11:00"), map[string]any{"close": 9.5}); err != nil {
		t.Fatal(err)
	}
	wantDec(t, "receivable at the ex time", f.b.Cash("CNY").Receivable, "500")
	wantDec(t, "cash at the ex time", f.b.Cash("CNY").Available, cash.Available.String())
	if err := host.ObserveBar(t.Context(), "600000", at("2024-03-11 11:00"), map[string]any{"close": 9.5}); err != nil {
		t.Fatal(err)
	}
	wantDec(t, "receivable after the pay time", f.b.Cash("CNY").Receivable, "0")
	wantDec(t, "cash paid once", f.b.Cash("CNY").Available.Sub(cash.Available), "500")
	if err := host.ObserveBar(t.Context(), "600000", at("2024-03-12 11:00"), map[string]any{"close": 4.75}); err != nil {
		t.Fatal(err)
	}
	if got := f.b.Position("sh").Long.Total(); got != 2000 {
		t.Fatalf("position after the split = %d, want 2000", got)
	}
	wantDec(t, "cash unchanged by the split", f.b.Cash("CNY").Available.Sub(cash.Available), "500")
	n := map[ledger.EventKind]int{}
	for _, k := range kinds {
		n[k]++
	}
	if n[ledger.EventDividend] != 1 || n[ledger.EventDividendPay] != 1 || n[ledger.EventSplit] != 1 {
		t.Fatalf("events applied %v, want one dividend, one pay, one split", n)
	}
}
