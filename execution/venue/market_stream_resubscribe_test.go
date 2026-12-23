package venue

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banexg"
)

// A rate-limited resubscription waits out the Retry-After (and holds the quote reads back) instead of retrying
// every 250ms.
func TestMarketStreamResubscribeWaitsOutARateLimit(t *testing.T) {
	exchange := &limitedWatchExchange{accountDepthExchange: &accountDepthExchange{updates: make(chan *banexg.OrderBook, 1)}}
	exchange.limited.Store(1) // Retry-After 11s
	ctx, cancel := context.WithTimeout(context.Background(), 1500*time.Millisecond)
	defer cancel()
	run := &marketRun{ctx: ctx, exchange: exchange, symbols: []string{"BTC/USDT:USDT"}}
	if updates := run.resubscribe(); updates != nil {
		t.Fatal("resubscribed inside the Retry-After window")
	}
	if left := time.UnixMilli(run.pausedUntil.Load()).Sub(wallNow()); left < 8*time.Second {
		t.Fatalf("quote reads paused for %s, want the Retry-After", left)
	}
	if calls := exchange.limited.Load(); calls != 0 {
		t.Fatalf("subscription was retried %d times inside the window", -calls)
	}
}
