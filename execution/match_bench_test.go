package execution

import (
	"context"
	"strconv"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

// BenchmarkMatchKernelBars is the cost of the pure OHLC match kernel (OHLCProfile.MatchPending) that the
// backtest matcher calls once per working order and bar: no state, no I/O, floats only.
func BenchmarkMatchKernelBars(b *testing.B) {
	const startMS = int64(1_700_000_040_000)
	bars := make([]*orm.SeriesOHLCV, 1024)
	for i := range bars {
		p := 100 + float64(i%7)
		bars[i] = &orm.SeriesOHLCV{Time: startMS + int64(i)*60_000, EndMS: startMS + int64(i+1)*60_000, Open: p, High: p + 3, Low: p - 3, Close: p + 1}
	}
	cases := []struct {
		name  string
		order func(i int) OHLCOrder
	}{
		{"limit_rest", func(i int) OHLCOrder {
			return OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 50, CreateAt: startMS - 60_000}
		}},
		{"limit_fill", func(i int) OHLCOrder {
			return OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 100 + float64(i%7), CreateAt: startMS + int64(i)*60_000 - 60_000}
		}},
		{"market", func(i int) OHLCOrder {
			return OHLCOrder{OrderType: banexg.OdTypeMarket, IsBuy: true, Enter: true, CreateAt: startMS + int64(i)*60_000 - 60_000}
		}},
		{"stop_limit", func(i int) OHLCOrder {
			return OHLCOrder{OrderType: banexg.OdTypeLimit, IsBuy: true, Enter: true, Price: 110, Stop: 101 + float64(i%7), CreateAt: startMS + int64(i)*60_000 - 60_000}
		}},
	}
	for _, legacy := range []bool{false, true} {
		profile := OHLCProfile{LegacyIntrabar: legacy}
		for _, c := range cases {
			b.Run(c.name+"/legacy="+strconv.FormatBool(legacy), func(b *testing.B) {
				orders := make([]OHLCOrder, len(bars))
				for i := range orders {
					orders[i] = c.order(i)
				}
				var sink float64
				b.ReportAllocs()
				for i := 0; b.Loop(); i++ {
					fill, _ := profile.MatchPending(bars[i&1023], orders[i&1023], 60, 15)
					sink += fill.Price
				}
				if sink == 0 {
					b.Fatal("kernel not evaluated")
				}
			})
		}
	}
}

func paperBenchQuote(bid, ask string, at int64) VisibleQuote {
	return VisibleQuote{Bid: intentPrice(bid), Ask: intentPrice(ask), AtMS: at, ReceivedMS: at, ValidUntilMS: 1 << 60}
}

func paperBenchAdapter(b *testing.B, backend string) *PaperAdapter {
	b.Helper()
	cash, fee, slip := intentPrice("1000000000000"), intentPrice("0.0005"), intentPrice("0.0001")
	if backend == "memory" {
		p, err := NewPaperAdapter(cash, fee, slip)
		if err != nil {
			b.Fatal(err)
		}
		return p
	}
	key := testIntent(Buy).Account
	store, err := OpenStoreWithLeaseDir(b.TempDir()+"/execution.db", key, b.TempDir())
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() { store.Close() })
	p, err := NewDurablePaperAdapter(cash, fee, slip, PaperBidAsk)
	if err != nil {
		b.Fatal(err)
	}
	if err := p.BindStore(store); err != nil {
		b.Fatal(err)
	}
	return p
}

func paperBenchOrder(id string, limit string, at int64) OrderIntent {
	return OrderIntent{ID: id, Instrument: ledgerInstrument(), Side: Buy, Steps: 10, PostOnly: true, Limit: intentPrice(limit), SubmitAtMS: at + 1,
		Observation: ExecutionObservation{Price: intentPrice("100"), Bid: intentPrice("99"), Ask: intentPrice("100"), AtMS: at, ValidUntilMS: 1 << 60},
		Allocations: []FillAllocation{{Strategy: "a", Steps: 10}}}
}

// BenchmarkPaperQuoteScan is the dry_run venue's cost of one non-filling quote against N resting limits
// (the counterpart of BenchmarkLocalMatchResting): scan only, nothing fills.
func BenchmarkPaperQuoteScan(b *testing.B) {
	for _, backend := range []string{"memory", "journal-sqlite"} {
		for _, n := range []int{1, 16, 256} {
			b.Run(backend+"/"+strconv.Itoa(n), func(b *testing.B) {
				p := paperBenchAdapter(b, backend)
				ctx := context.Background()
				for k := range n {
					if _, err := p.Submit(ctx, paperBenchOrder("o"+strconv.Itoa(k), "50", 10), "c"+strconv.Itoa(k)); err != nil {
						b.Fatal(err)
					}
				}
				quote := paperBenchQuote("99", "100", 20)
				b.ReportAllocs()
				b.ResetTimer()
				for i := int64(0); b.Loop(); i++ {
					quote.AtMS, quote.ReceivedMS = 20+i, 20+i
					if _, err := p.AdvanceQuote(ctx, "BTC", quote, 20+i); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N)/float64(n), "ns/order-quote")
			})
		}
	}
}

// BenchmarkPaperQuoteFill is the dry_run venue's cost of one resting limit that fills on the next quote:
// submit (resting) plus the filling AdvanceQuote, on the in-memory book (rule-less instrument).
func BenchmarkPaperQuoteFill(b *testing.B) {
	for _, backend := range []string{"memory", "journal-sqlite"} {
		b.Run(backend, func(b *testing.B) {
			p := paperBenchAdapter(b, backend)
			ctx := context.Background()
			b.ReportAllocs()
			b.ResetTimer()
			for i := int64(0); b.Loop(); i++ {
				at := 10 + i*3
				id := "o" + strconv.FormatInt(i, 10)
				if _, err := p.Submit(ctx, paperBenchOrder(id, "98", at), "c"+id); err != nil {
					b.Fatal(err)
				}
				ids, err := p.AdvanceQuote(ctx, "BTC", paperBenchQuote("97", "98", at+2), at+2)
				if err != nil || len(ids) != 1 {
					b.Fatal(ids, err)
				}
			}
		})
	}
}
