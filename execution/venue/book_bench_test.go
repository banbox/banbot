package venue

import (
	"strconv"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

// BenchmarkBookTrade is the in-memory ledger's cost per fill: a rule-bound futures round trip (open, then
// close-today) with rule fees, buckets, realised PnL and cash, without journal retention or event dedupe.
func BenchmarkBookTrade(b *testing.B) {
	inst := cnFuture(b, "rb2410", "rb", "XSGE", 10, 1, func(s *rule.Spec) { s.Cover = "close_today" })
	book, err := ledger.NewBook(ledger.BookOptions{Base: "CNY", NoDedup: true})
	if err != nil {
		b.Fatal(err)
	}
	if err := book.Register(inst); err != nil {
		b.Fatal(err)
	}
	if _, err := book.Apply(ledger.BookEvent{ID: "dep", Kind: ledger.EventDeposit, Currency: "CNY", Amount: bd("100000000")}); err != nil {
		b.Fatal(err)
	}
	ids := make([]string, 1024)
	for n := range ids {
		ids[n] = "t" + strconv.Itoa(n)
	}
	open := ledger.Trade{Instrument: inst.ID, Side: ledger.Buy, Offset: rule.OffsetOpen, Steps: 2, Price: bd("3500")}
	closeToday := ledger.Trade{Instrument: inst.ID, Side: ledger.Sell, Offset: rule.OffsetCloseToday, Steps: 2, Price: bd("3510")}
	b.ReportAllocs()
	b.ResetTimer()
	for n := range b.N {
		t := open
		if n&1 == 1 {
			t = closeToday
		}
		t.ID = ids[n&1023]
		if _, err := book.ApplyTrade(t); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkBookValue is the cost of valuing an account holding 25 futures positions when one mark changes
// between two valuations (a bar of one instrument): the other positions are served from the per-position cache.
func BenchmarkBookValue(b *testing.B) {
	book, err := ledger.NewBook(ledger.BookOptions{Base: "CNY", NoDedup: true})
	if err != nil {
		b.Fatal(err)
	}
	marks := ledger.MarkTable{}
	ids := make([]string, 25)
	for n := range ids {
		id := "rb" + strconv.Itoa(2400+n)
		ids[n] = id
		inst := cnFuture(b, id, "rb", "XSGE", 10, 1, func(s *rule.Spec) { s.Cover = "close_today" })
		if err := book.Register(inst); err != nil {
			b.Fatal(err)
		}
		marks[id] = bd("3500")
	}
	if _, err := book.Apply(ledger.BookEvent{ID: "dep", Kind: ledger.EventDeposit, Currency: "CNY", Amount: bd("100000000")}); err != nil {
		b.Fatal(err)
	}
	for n, id := range ids {
		if _, err := book.ApplyTrade(ledger.Trade{ID: "o" + strconv.Itoa(n), Instrument: id, Side: ledger.Buy, Offset: rule.OffsetOpen, Steps: 2, Price: bd("3500")}); err != nil {
			b.Fatal(err)
		}
	}
	prices := [2]dnum.Dec{bd("3501"), bd("3502")}
	b.ReportAllocs()
	b.ResetTimer()
	for n := range b.N {
		marks[ids[n%len(ids)]] = prices[n&1]
		if v, err := book.Value(marks, nil); err != nil || !v.Available {
			b.Fatal(err, v)
		}
	}
}
