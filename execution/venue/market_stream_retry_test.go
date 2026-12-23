package venue

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// flakyDepthExchange fails the first snapshotFails depth reads and watchFails subscriptions with a transport error.
type flakyDepthExchange struct {
	accountDepthExchange
	snapshotFails, watchFails atomic.Int32
	snapshots, subscriptions  atomic.Int32
}

func (e *flakyDepthExchange) FetchOrderBook(symbol string, depth int, params map[string]any) (*banexg.OrderBook, *errs.Error) {
	e.snapshots.Add(1)
	if e.snapshotFails.Add(-1) >= 0 {
		return nil, errs.NewMsg(errs.CodeNetFail, "connection reset")
	}
	return e.accountDepthExchange.FetchOrderBook(symbol, depth, params)
}

func (e *flakyDepthExchange) WatchOrderBooks(symbols []string, depth int, params map[string]any) (chan *banexg.OrderBook, *errs.Error) {
	e.subscriptions.Add(1)
	if e.watchFails.Add(-1) >= 0 {
		return nil, errs.NewMsg(errs.CodeNetFail, "dial timeout")
	}
	return e.accountDepthExchange.WatchOrderBooks(symbols, depth, params)
}

func fastStartRetries(t *testing.T) {
	saved := startRetryDelays
	startRetryDelays = []time.Duration{time.Millisecond, time.Millisecond, time.Millisecond}
	t.Cleanup(func() { startRetryDelays = saved })
}

func startFlaky(service *account.SharedAccount, exchange *flakyDepthExchange, activated *atomic.Int32) (*AccountMarketStream, error) {
	return StartBanexgMarketStream(context.Background(), service, exchange, []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: ledgerInstrument()}}, 5*time.Second, nil,
		func(*account.SharedAccountBorrow) error { activated.Add(1); return nil })
}

func TestMarketStreamStartSurvivesTransportFailures(t *testing.T) {
	fastStartRetries(t)
	_, service := bootstrapService(t)
	exchange := &flakyDepthExchange{accountDepthExchange: accountDepthExchange{updates: make(chan *banexg.OrderBook)}}
	exchange.snapshotFails.Store(2)
	exchange.watchFails.Store(3)
	var activated atomic.Int32
	stream, err := startFlaky(service, exchange, &activated)
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if exchange.subscriptions.Load() != 4 || activated.Load() != 1 {
		t.Fatalf("subscriptions=%d activated=%d", exchange.subscriptions.Load(), activated.Load())
	}
}

func TestMarketStreamStartFailsWholeAfterTheLastAttempt(t *testing.T) {
	fastStartRetries(t)
	for name, c := range map[string]struct {
		fail func(*flakyDepthExchange)
		want []string
	}{
		"snapshot":     {func(e *flakyDepthExchange) { e.snapshotFails.Store(100) }, []string{"depth snapshot unavailable", "connection reset", "4 attempts"}},
		"subscription": {func(e *flakyDepthExchange) { e.watchFails.Store(100) }, []string{"depth subscription unavailable", "dial timeout", "4 attempts"}},
	} {
		t.Run(name, func(t *testing.T) {
			_, service := bootstrapService(t)
			exchange := &flakyDepthExchange{accountDepthExchange: accountDepthExchange{updates: make(chan *banexg.OrderBook)}}
			c.fail(exchange)
			var activated atomic.Int32
			stream, err := startFlaky(service, exchange, &activated)
			if err == nil {
				stream.Close()
				t.Fatal("started without market data")
			}
			for _, want := range c.want {
				if !strings.Contains(err.Error(), want) {
					t.Fatalf("error %q lacks %q", err, want)
				}
			}
			if activated.Load() != 0 {
				t.Fatal("reporting activated on a failed start")
			}
			// nothing of the failed start holds the account: the same account starts when the network is back
			exchange.snapshotFails.Store(0)
			exchange.watchFails.Store(0)
			stream, err = startFlaky(service, exchange, &activated)
			if err != nil {
				t.Fatal(err)
			}
			stream.Close()
		})
	}
}

// Stopping during the retries ends the start at once.
func TestMarketStreamStartRetryHonoursCancel(t *testing.T) {
	saved := startRetryDelays
	startRetryDelays = []time.Duration{time.Hour}
	t.Cleanup(func() { startRetryDelays = saved })
	_, service := bootstrapService(t)
	exchange := &flakyDepthExchange{accountDepthExchange: accountDepthExchange{updates: make(chan *banexg.OrderBook)}}
	exchange.snapshotFails.Store(100)
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	_, err := StartBanexgMarketStream(ctx, service, exchange, []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: ledgerInstrument()}}, 5*time.Second, nil, nil)
	if err == nil || exchange.snapshots.Load() != 1 {
		t.Fatalf("err=%v snapshots=%d", err, exchange.snapshots.Load())
	}
}
