package venue

import (
	"strconv"
	"testing"

	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/market/rule"
)

// BenchmarkBookValueMany values an account holding 100 positions (of 200 registered instruments) in five settlement
// currencies when one mark changes between two valuations: "full" prices every position (ValueFull), "tracked" is
// the incremental Value the order manager uses. The FX rates are looked up on every valuation.
func BenchmarkBookValueMany(b *testing.B) {
	for _, mode := range []string{"full", "tracked"} {
		b.Run(mode, func(b *testing.B) {
			book, err := ledger.NewBook(ledger.BookOptions{Base: "USD", NoDedup: true})
			if err != nil {
				b.Fatal(err)
			}
			if mode == "tracked" {
				book.TrackMarks()
			}
			quotes := []string{"EUR", "JPY", "GBP", "CHF", "CAD"}
			marks := ledger.MarkTable{}
			fx := ledger.FXTable{"EUR/USD": bd("1.08"), "JPY/USD": bd("0.0067"), "GBP/USD": bd("1.27"), "CHF/USD": bd("1.12"), "CAD/USD": bd("0.73")}
			ids := make([]string, 200)
			for n := range ids {
				id := "F" + strconv.Itoa(n)
				ids[n] = id
				quote := quotes[n%len(quotes)]
				inst := bookInstrument(b, id, "forex", rule.Spec{Symbol: "EUR/" + quote, Scope: "oanda", Asset: "forex", Kind: rule.KindSpot, Base: "EUR", Quote: quote, QtyStep: 1000, Tick: 0.00001}, 2, nil)
				if err := book.Register(inst); err != nil {
					b.Fatal(err)
				}
				marks[id] = bd("1.1")
			}
			for _, c := range append([]string{"USD"}, quotes...) {
				if _, err := book.Apply(ledger.BookEvent{ID: "dep" + c, Kind: ledger.EventDeposit, Currency: c, Amount: bd("1000000000")}); err != nil {
					b.Fatal(err)
				}
			}
			for n := 0; n < 100; n++ {
				if _, err := book.ApplyTrade(ledger.Trade{ID: "t" + strconv.Itoa(n), Instrument: ids[n], Side: ledger.Buy, Steps: 100000, Price: bd("1.1")}); err != nil {
					b.Fatal(err)
				}
			}
			prices := [2]dnum.Dec{bd("1.1001"), bd("1.1002")}
			if v, err := book.Value(marks, fx); err != nil || !v.Available {
				b.Fatal(err, v)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for n := range b.N {
				id := ids[n%100]
				marks[id] = prices[n&1]
				book.MarkMoved(id)
				if v, err := book.Value(marks, fx); err != nil || !v.Available {
					b.Fatal(err, v)
				}
			}
		})
	}
}
