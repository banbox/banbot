package venue

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
)

// The venue closes the depth channel when the stream's context ends, so supervise can find both ready and take
// either: a closed channel after Close is not an interrupted subscription. The choice is random per run, so the
// loop takes the channel branch with certainty for practical purposes.
func TestAccountMarketStreamCloseIsNotAnInterruption(t *testing.T) {
	_, service := bootstrapService(t)
	updates := make(chan *banexg.OrderBook)
	close(updates)
	for range 200 {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		run := &marketRun{ctx: ctx, cancel: cancel, borrow: service.Borrow(), units: []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: ledgerInstrument()}},
			sourceErrors: map[string]error{}, stream: &AccountMarketStream{cancel: cancel, done: make(chan struct{})}}
		run.supervise(updates)
		if err := run.stream.Close(); err != nil {
			t.Fatal("closing the stream reported an error:", err)
		}
	}
}

// A quote read before Close and published after it fails on the cancelled context: Close does not report that.
func TestAccountMarketStreamCloseIgnoresAQuotePublishedAfterIt(t *testing.T) {
	borrow, service := bootstrapService(t)
	fundStrategies(t, service.AccountStore)
	if err := borrow.RegisterRiskPolicy("v1", domainRisk()); err != nil {
		t.Fatal(err)
	}
	if err := borrow.Reconcile("market-close", time.Now().UnixMilli()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	unit := ledgerInstrument()
	run := &marketRun{ctx: ctx, cancel: cancel, account: service, borrow: borrow, quotes: map[string]ledger.VisibleQuote{},
		stream: &AccountMarketStream{cancel: cancel, done: make(chan struct{})}}
	now := time.Now().UnixMilli()
	run.publishQuote(unit, ledger.VisibleQuote{Bid: intentPrice("100"), Ask: intentPrice("100"), AtMS: now, ReceivedMS: now, ValidUntilMS: now + 60_000})
	if err := run.stream.Err(); err != nil {
		t.Fatal("a closed stream recorded an error:", err)
	}
}
