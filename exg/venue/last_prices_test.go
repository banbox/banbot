package venue

import (
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type lastPriceTickerStub struct{ bareVenueStub }

func (v *lastPriceTickerStub) FetchTicker(string, map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	return nil, nil
}

func (v *lastPriceTickerStub) FetchTickers([]string, map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	return []*banexg.Ticker{{Symbol: "BTC/USDT", Last: 42, Bid: 41, Ask: 43}}, nil
}

// A venue behind a wrapper that carries only the core methods (the runtime's sender fence) still serves last
// prices: from its LastPriceFetcher when it has one, else from its tickers.
func TestFetchLastPricesThroughWrapper(t *testing.T) {
	wrapped := &wrapperStub{Venue: &lastPriceTickerStub{bareVenueStub{id: "x"}}}
	items, err := FetchLastPrices(wrapped, nil, 0, nil)
	if err != nil || len(items) != 1 || items[0].Symbol != "BTC/USDT" || items[0].Price != 42 {
		t.Fatalf("last prices %v, err %v", items, err)
	}
	if _, err := FetchLastPrices(&wrapperStub{Venue: &bareVenueStub{id: "x"}}, nil, 0, nil); !IsNotSupported(err) {
		t.Fatalf("venue without tickers: err %v, want not-supported", err)
	}
}
