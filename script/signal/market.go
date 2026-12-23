package signal

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/banbox/banbot/script"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// TickerVenue is the part of an exchange venue the market reader uses.
type TickerVenue interface {
	GetMarket(symbol string) (*banexg.Market, *errs.Error)
	FetchTicker(symbol string, params map[string]interface{}) (*banexg.Ticker, *errs.Error)
	FetchFundingRate(symbol string, params map[string]interface{}) (*banexg.FundingRateCur, *errs.Error)
}

const (
	tickerTTL  = 2 * time.Second
	fundingTTL = time.Minute
)

type venueReader struct {
	venueOf func(q script.MarketQuery) TickerVenue
	now     func() time.Time

	mu    sync.Mutex
	cache map[string]cachedQuote
}

type cachedQuote struct {
	at      time.Time
	ticker  script.Ticker
	funding *script.Funding
}

// NewMarketReader serves public quotes of the venue venueOf returns (nil: the instrument is not served), cached
// briefly so that many rules and ticks share one request. Requests go through the venue's own rate limiter.
func NewMarketReader(venueOf func(q script.MarketQuery) TickerVenue) script.MarketReader {
	return &venueReader{venueOf: venueOf, now: time.Now, cache: map[string]cachedQuote{}}
}

func (r *venueReader) lookup(key string, ttl time.Duration) (cachedQuote, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	c, ok := r.cache[key]
	return c, ok && r.now().Sub(c.at) < ttl
}

func (r *venueReader) store(key string, c cachedQuote) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if len(r.cache) > 2000 {
		clear(r.cache)
	}
	c.at = r.now()
	r.cache[key] = c
}

func (r *venueReader) venue(q script.MarketQuery) (TickerVenue, error) {
	if ex := r.venueOf(q); ex != nil {
		return ex, nil
	}
	return nil, &script.ScriptError{Kind: "data_missing", Message: fmt.Sprintf("no market of this runtime serves %s", q.Symbol)}
}

func marketErr(what, symbol string, err error) error {
	return &script.ScriptError{Kind: "data_missing", Message: what + " " + symbol + ": " + err.Error(), Retry: true}
}

func (r *venueReader) Ticker(ctx context.Context, q script.MarketQuery) (script.Ticker, error) {
	key := "t|" + q.Exchange + "|" + q.Market + "|" + q.Symbol
	if c, ok := r.lookup(key, tickerTTL); ok {
		return c.ticker, nil
	}
	ex, err := r.venue(q)
	if err != nil {
		return script.Ticker{}, err
	}
	t, e := ex.FetchTicker(q.Symbol, map[string]interface{}{banexg.ParamContext: ctx})
	if e != nil {
		return script.Ticker{}, marketErr("ticker", q.Symbol, e)
	}
	if t == nil || t.Last <= 0 {
		return script.Ticker{}, marketErr("ticker", q.Symbol, errors.New("no price"))
	}
	res := script.Ticker{Last: t.Last, Bid: t.Bid, Ask: t.Ask, TS: t.TimeStamp}
	r.store(key, cachedQuote{ticker: res})
	return res, nil
}

func (r *venueReader) Funding(ctx context.Context, q script.MarketQuery) (*script.Funding, error) {
	key := "f|" + q.Exchange + "|" + q.Market + "|" + q.Symbol
	if c, ok := r.lookup(key, fundingTTL); ok {
		return c.funding, nil
	}
	ex, err := r.venue(q)
	if err != nil {
		return nil, err
	}
	market, e := ex.GetMarket(q.Symbol)
	if e != nil {
		return nil, marketErr("funding", q.Symbol, e)
	}
	var res *script.Funding
	if market.Swap {
		rate, e := ex.FetchFundingRate(q.Symbol, map[string]interface{}{banexg.ParamContext: ctx})
		if e != nil {
			return nil, marketErr("funding", q.Symbol, e)
		}
		if rate != nil {
			res = &script.Funding{Rate: rate.FundingRate, NextFundingMS: rate.NextFundingTimestamp}
			if res.NextFundingMS == 0 {
				res.NextFundingMS = rate.FundingTimestamp
			}
		}
	}
	r.store(key, cachedQuote{funding: res})
	return res, nil
}
