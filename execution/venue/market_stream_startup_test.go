package venue

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type limitedSeedExchange struct {
	*accountDepthExchange
	limited atomic.Int32
}

func (e *limitedSeedExchange) FetchOrderBook(symbol string, limit int, params map[string]any) (*banexg.OrderBook, *errs.Error) {
	if e.limited.Add(-1) >= 0 {
		err := errs.NewMsg(errs.CodeRateLimit, "HTTP 429")
		err.Data = int64(9)
		return nil, err
	}
	return e.accountDepthExchange.FetchOrderBook(symbol, limit, params)
}

// A start during a venue rate limit waits out the Retry-After instead of failing the account registration.
func TestMarketStreamStartWaitsOutARateLimit(t *testing.T) {
	var waits []time.Duration
	saved := account.StartupRetry
	defer func() { account.StartupRetry = saved }()
	account.StartupRetry.Sleep = func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }

	_, service := bootstrapService(t)
	exchange := &limitedSeedExchange{accountDepthExchange: &accountDepthExchange{updates: make(chan *banexg.OrderBook, 1)}}
	exchange.limited.Store(2)
	stream, err := StartBanexgMarketStream(context.Background(), service, exchange, []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: ledgerInstrument()}}, 5*time.Second, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if len(waits) != 2 || waits[0] != 9*time.Second {
		t.Fatal(waits)
	}
}

type limitedWatchExchange struct {
	*accountDepthExchange
	limited atomic.Int32
}

func (e *limitedWatchExchange) WatchOrderBooks(symbols []string, depth int, params map[string]any) (chan *banexg.OrderBook, *errs.Error) {
	if e.limited.Add(-1) >= 0 {
		err := errs.NewMsg(errs.CodeRateLimit, "HTTP 429")
		err.Data = int64(11)
		return nil, err
	}
	return e.accountDepthExchange.WatchOrderBooks(symbols, depth, params)
}

// A rate-limited depth subscription at start is retried after the Retry-After.
func TestMarketStreamSubscribeWaitsOutARateLimit(t *testing.T) {
	var waits []time.Duration
	saved := account.StartupRetry
	defer func() { account.StartupRetry = saved }()
	account.StartupRetry.Sleep = func(_ context.Context, d time.Duration) error { waits = append(waits, d); return nil }

	_, service := bootstrapService(t)
	exchange := &limitedWatchExchange{accountDepthExchange: &accountDepthExchange{updates: make(chan *banexg.OrderBook, 1)}}
	exchange.limited.Store(1)
	stream, err := StartBanexgMarketStream(context.Background(), service, exchange, []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: ledgerInstrument()}}, 5*time.Second, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if len(waits) != 1 || waits[0] != 11*time.Second {
		t.Fatal(waits)
	}
}
