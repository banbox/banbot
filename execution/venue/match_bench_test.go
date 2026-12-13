package venue

import (
	"context"
	"strconv"
	"testing"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
)


func paperBenchQuote(bid, ask string, at int64) ledger.VisibleQuote {
	return ledger.VisibleQuote{Bid: intentPrice(bid), Ask: intentPrice(ask), AtMS: at, ReceivedMS: at, ValidUntilMS: 1 << 60}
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
	key := testIntent(ledger.Buy).Account
	store, err := store.OpenStoreWithLeaseDir(b.TempDir()+"/execution.db", key, b.TempDir())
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


func paperBenchOrder(id string, limit string, at int64) ledger.OrderIntent {
	return ledger.OrderIntent{ID: id, Instrument: ledgerInstrument(), Side: ledger.Buy, Steps: 10, PostOnly: true, Limit: intentPrice(limit), SubmitAtMS: at + 1,
		Observation: ledger.ExecutionObservation{Price: intentPrice("100"), Bid: intentPrice("99"), Ask: intentPrice("100"), AtMS: at, ValidUntilMS: 1 << 60},
		Allocations: []ledger.FillAllocation{{Strategy: "a", Steps: 10}}}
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
