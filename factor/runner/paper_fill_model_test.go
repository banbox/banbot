package runner

import (
	"context"
	"math"
	"testing"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/factor/backtest"
)

func TestNativePaperFillModelNeverFabricatesMissingSpread(t *testing.T) {
	for _, model := range []account.PaperFillModel{account.PaperBidAsk, account.PaperMidEntryMarketExit} {
		c := paperConfig(t, ArchiveConfig(t, false))
		c.Execution.PaperFillModel = model
		sink, done, err := NewPaperSink(context.Background(), c)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []backtest.Quote{{Price: 100, AtMS: 10, AvailableAt: 10}, {Price: 100, Bid: 101, Ask: 100, AtMS: 10, AvailableAt: 10}, {Price: 100, Bid: 99, Ask: math.Inf(1), AtMS: 10, AvailableAt: 10}} {
			if err = sink.ObserveQuote(context.Background(), 1, q, 10); err == nil {
				t.Fatal("runner manufactured bid/ask", model, q)
			}
			if len(sink.Marks) != 0 || len(sink.Observed) != 0 {
				t.Fatal("invalid spread published mark")
			}
		}
		q := backtest.Quote{Price: 100, Bid: 99, Ask: 101, AtMS: 10, AvailableAt: 10}
		if err = sink.ObserveQuote(context.Background(), 1, q, 10); err != nil {
			t.Fatal(err)
		}
		if err = done(); err != nil {
			t.Fatal(err)
		}
	}
}
