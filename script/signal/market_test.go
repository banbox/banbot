package signal

import (
	"testing"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type tickerVenue struct {
	banexg.Venue
	banexg.TickerFetcher // the rest of the capability; only FetchTicker is called
	params map[string]interface{}
}

func (v *tickerVenue) FetchTicker(_ string, params map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	v.params = params
	return &banexg.Ticker{Last: 10}, nil
}

// banexg serves a 24h ticker from disk for 30 minutes unless told not to.
func TestMarketReaderAsksForTheCurrentTicker(t *testing.T) {
	v := &tickerVenue{Venue: &banexg.Exchange{}}
	r := NewMarketReader(func(script.MarketQuery) banexg.Venue { return v })
	got, err := r.Ticker(t.Context(), script.MarketQuery{Symbol: "BTC/USDT"})
	if err != nil || got.Last != 10 || v.params[banexg.ParamNoCache] != true {
		t.Fatalf("%v %+v %v", err, got, v.params)
	}
}
