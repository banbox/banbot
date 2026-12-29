package marketstate

import (
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type priceTickerExchange struct {
	banexg.Venue
	calls int
	price float64
}

func (exchange *priceTickerExchange) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "binance"} }

func (exchange *priceTickerExchange) FetchTickers([]string, map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	exchange.calls++
	return []*banexg.Ticker{{Symbol: "BTC/USDT", Ask: exchange.price, Bid: exchange.price}}, nil
}

func TestPriceRefreshIsolationAndThrottle(t *testing.T) {
	btc := &orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	symbols := catalog.NewCatalogForVenue("binance")
	if err := symbols.SetInstruments([]*orm.Instrument{btc}); err != nil {
		t.Fatal(err)
	}
	first, second := NewPriceState(), NewPriceState()
	firstExchange := &priceTickerExchange{price: 100}
	secondExchange := &priceTickerExchange{price: 200}
	for _, nowMS := range []int64{10_000, 11_000} {
		if err := first.RefreshLatestPriceAt(nowMS, firstExchange, symbols, btc); err != nil {
			t.Fatal(err)
		}
		if err := second.RefreshLatestPriceAt(nowMS, secondExchange, symbols, btc); err != nil {
			t.Fatal(err)
		}
	}
	if firstExchange.calls != 1 || secondExchange.calls != 1 {
		t.Fatalf("refresh counts: %d, %d", firstExchange.calls, secondExchange.calls)
	}
	if first.GetPriceSafeExpAt(11_000, btc.ID, "", 60_000) != 100 || second.GetPriceSafeExpAt(11_000, btc.ID, "", 60_000) != 200 {
		t.Fatal("runtime price caches interfered")
	}
}

func (exchange *priceTickerExchange) FetchTicker(string, map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	return nil, nil
}

type limitedTickerExchange struct{ priceTickerExchange }

func (exchange *limitedTickerExchange) FetchTickers(symbols []string, params map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	if exchange.calls == 0 {
		exchange.calls++
		err := errs.NewMsg(errs.CodeRateLimit, "HTTP 429")
		err.Data = int64(20)
		return nil, err
	}
	return exchange.priceTickerExchange.FetchTickers(symbols, params)
}

// A rate-limited ticker refresh is not repeated before the venue's Retry-After.
func TestPriceRefreshWaitsOutARateLimit(t *testing.T) {
	btc := &orm.Instrument{ID: 7, Scope: "binance", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	symbols := catalog.NewCatalogForVenue("binance")
	if err := symbols.SetInstruments([]*orm.Instrument{btc}); err != nil {
		t.Fatal(err)
	}
	prices, exchange := NewPriceState(), &limitedTickerExchange{priceTickerExchange{price: 100}}
	for _, nowMS := range []int64{10_000, 14_000, 29_000} {
		if err := prices.RefreshLatestPriceAt(nowMS, exchange, symbols, btc); err == nil || err.Code != errs.CodeRateLimit {
			t.Fatalf("at %d: %v, want the rate limit", nowMS, err)
		}
	}
	if exchange.calls != 1 {
		t.Fatalf("%d requests inside the window", exchange.calls)
	}
	if err := prices.RefreshLatestPriceAt(30_000, exchange, symbols, btc); err != nil || exchange.calls != 2 {
		t.Fatalf("after the window: %v, %d requests", err, exchange.calls)
	}
}
