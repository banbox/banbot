package venue

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// transportFaults are the transient failures of a public market data read: class by the code banexg reports.
var transportFaults = []struct {
	name string
	err  func() *errs.Error
}{
	{"unexpected EOF", func() *errs.Error { return errs.NewMsg(errs.CodeNetFail, "unexpected EOF") }},
	{"timeout", func() *errs.Error { return errs.NewMsg(errs.CodeTimeout, "context deadline exceeded") }},
	{"connection reset", func() *errs.Error { return errs.NewMsg(errs.CodeNetFail, "read: connection reset by peer") }},
	{"HTTP 5xx", func() *errs.Error { return errs.NewMsg(errs.CodeServerError, "502 bad gateway") }},
	{"HTTP 429", func() *errs.Error { return errs.NewMsg(errs.CodeRateLimit, "too many requests") }},
}

// faultyMarketExchange fails depth and ticker reads while a fault is set.
type faultyMarketExchange struct {
	accountDepthExchange
	depthFault, tickerFault atomic.Pointer[errs.Error]
	tickers                 atomic.Int32
}

func (e *faultyMarketExchange) FetchOrderBook(symbol string, depth int, params map[string]any) (*banexg.OrderBook, *errs.Error) {
	if err := e.depthFault.Load(); err != nil {
		return nil, err
	}
	return e.accountDepthExchange.FetchOrderBook(symbol, depth, params)
}

func (e *faultyMarketExchange) FetchTicker(symbol string, _ map[string]any) (*banexg.Ticker, *errs.Error) {
	e.tickers.Add(1)
	if err := e.tickerFault.Load(); err != nil {
		return nil, err
	}
	return &banexg.Ticker{Symbol: symbol, Last: 90, TimeStamp: time.Now().UnixMilli()}, nil
}

func (e *faultyMarketExchange) FetchTickers([]string, map[string]any) ([]*banexg.Ticker, *errs.Error) {
	return nil, errs.NewMsg(errs.CodeNotSupport, "unused")
}

func waitQuote(t *testing.T, borrow *account.SharedAccountBorrow, id string, within time.Duration, ok func(ledger.VisibleQuote, error) bool) {
	t.Helper()
	deadline := time.Now().Add(within)
	for {
		q, err := borrow.VisibleQuote(context.Background(), id, time.Now().UnixMilli())
		if ok(q, err) {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("quote = %+v, %v", q, err)
		}
		time.Sleep(5 * time.Millisecond)
	}
}

func TestMarketStreamDegradesThroughTransportFaults(t *testing.T) {
	for _, fault := range transportFaults {
		t.Run(fault.name, func(t *testing.T) {
			borrow, service := bootstrapService(t)
			defer borrow.Release()
			unit := ledgerInstrument()
			exchange := &faultyMarketExchange{accountDepthExchange: accountDepthExchange{updates: make(chan *banexg.OrderBook)}}
			stream, err := StartBanexgMarketStream(context.Background(), service, exchange, []BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: unit}}, time.Second, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			defer stream.Close()
			limited := fault.err().Code == errs.CodeRateLimit

			// depth fails, the ticker answers: after the held quote's TTL a current ticker price takes over
			exchange.depthFault.Store(fault.err())
			if limited {
				// a rate limit is waited out: no extra request, and no price once the TTL ends
				waitQuote(t, borrow, unit.ID, 3*time.Second, func(_ ledger.VisibleQuote, err error) bool { return errors.Is(err, account.ErrAccountQuoteNotVisible) })
				if exchange.tickers.Load() != 0 {
					t.Fatal("a rate limited source was asked for tickers")
				}
			} else {
				waitQuote(t, borrow, unit.ID, 3*time.Second, func(q ledger.VisibleQuote, err error) bool {
					return err == nil && q.Fallback && q.Bid.InexactFloat64() == 90
				})
			}
			// no price at all: the failure keeps its class and is transient, never a configuration error
			exchange.tickerFault.Store(fault.err())
			waitQuote(t, borrow, unit.ID, 3*time.Second, func(_ ledger.VisibleQuote, err error) bool {
				var typed *errs.Error
				return errors.As(err, &typed) && typed.Code == fault.err().Code && account.TransientAccountReadError(err)
			})
			// the source recovers by itself (a rate limit only after the venue's pause, not waited for here)
			if !limited {
				exchange.depthFault.Store(nil)
				waitQuote(t, borrow, unit.ID, 3*time.Second, func(q ledger.VisibleQuote, err error) bool { return err == nil && !q.Fallback })
			}
		})
	}
}

type fixedTicker struct {
	faultyMarketExchange
	ticker banexg.Ticker
}

func (e *fixedTicker) FetchTicker(symbol string, _ map[string]any) (*banexg.Ticker, *errs.Error) {
	ticker := e.ticker
	ticker.Symbol = symbol
	return &ticker, nil
}

// The fallback never prices from a ticker without a time, older than the quote TTL, or without a usable price.
func TestMarketStreamTickerFallbackRefusesStaleOrEmptyPrices(t *testing.T) {
	now := time.Now().UnixMilli()
	for name, ticker := range map[string]banexg.Ticker{
		"no time":  {Last: 90},
		"expired":  {Last: 90, TimeStamp: now - 2000},
		"no price": {TimeStamp: now},
	} {
		run := &marketRun{ctx: context.Background(), ttl: time.Second, exchange: &fixedTicker{ticker: ticker}}
		if q, ok := run.fallbackQuote("BTC/USDT:USDT"); ok {
			t.Errorf("%s: priced %+v", name, q)
		}
	}
}
