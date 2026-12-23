package signal

import (
	"context"
	"testing"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

type quoteVenue struct {
	banexg.Venue
	tickers, funding int
	params           map[string]interface{}
}

func (v *quoteVenue) GetMarket(symbol string) (*banexg.Market, *errs.Error) {
	return &banexg.Market{Symbol: symbol, Swap: symbol == "BTC/USDT:USDT"}, nil
}

func (v *quoteVenue) FetchTicker(_ string, params map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	v.tickers++
	v.params = params
	return &banexg.Ticker{Last: 5, Bid: 4, Ask: 6, TimeStamp: 9}, nil
}
func (v *quoteVenue) FetchTickers([]string, map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	return nil, nil
}
func (v *quoteVenue) FetchFundingRate(string, map[string]interface{}) (*banexg.FundingRateCur, *errs.Error) {
	v.funding++
	return &banexg.FundingRateCur{FundingRate: 0.01, NextFundingTimestamp: 77}, nil
}
func (v *quoteVenue) FetchFundingRates([]string, map[string]interface{}) ([]*banexg.FundingRateCur, *errs.Error) {
	return nil, nil
}
func (v *quoteVenue) FetchFundingRateHistory(string, int64, int, map[string]interface{}) ([]*banexg.FundingRate, *errs.Error) {
	return nil, nil
}

func TestMarketReaderCachesAndHasNoSpotFunding(t *testing.T) {
	ex := &quoteVenue{}
	r := NewMarketReader(func(q script.MarketQuery) banexg.Venue {
		if q.Symbol == "NONE" {
			return nil
		}
		return ex
	})
	ctx := context.Background()
	for i := 0; i < 3; i++ {
		tk, err := r.Ticker(ctx, script.MarketQuery{Symbol: "BTC/USDT"})
		if err != nil || tk != (script.Ticker{Last: 5, Bid: 4, Ask: 6, TS: 9}) {
			t.Fatal(tk, err)
		}
		f, err := r.Funding(ctx, script.MarketQuery{Symbol: "BTC/USDT:USDT"})
		if err != nil || f.Rate != 0.01 || f.NextFundingMS != 77 {
			t.Fatal(f, err)
		}
		if f, err = r.Funding(ctx, script.MarketQuery{Symbol: "BTC/USDT"}); err != nil || f != nil {
			t.Fatal("spot has no funding", f, err)
		}
	}
	if ex.tickers != 1 || ex.funding != 1 {
		t.Fatal("not cached", ex.tickers, ex.funding)
	}
	if _, err := r.Ticker(ctx, script.MarketQuery{Symbol: "NONE"}); err == nil {
		t.Fatal("an unserved instrument must fail")
	}
}

// banexg serves a 24h ticker from disk for 30 minutes unless told not to.
func TestMarketReaderAsksForTheCurrentTicker(t *testing.T) {
	v := &quoteVenue{}
	r := NewMarketReader(func(script.MarketQuery) banexg.Venue { return v })
	if _, err := r.Ticker(t.Context(), script.MarketQuery{Symbol: "BTC/USDT"}); err != nil || v.params[banexg.ParamNoCache] != true {
		t.Fatal(err, v.params)
	}
}
