package venue

import (
	"maps"
	"time"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// TickerDiskCacheTTL is the longest an adapter serves a 24h ticker from its on-disk response cache instead of the
// venue (Binance). The cache suits readers of rolling 24h statistics, and the replay of recorded responses with
// the network disabled; it does not say how old an answer is, so it cannot serve a reader of prices.
const TickerDiskCacheTTL = 30 * time.Minute

// freshParams is params for a request whose answer must be at most maxAge old: an age the disk cache cannot
// guarantee goes to the venue. The caller's map is not changed. With the network disabled such a request fails
// rather than being answered from the cache.
func freshParams(params map[string]interface{}, maxAge time.Duration) map[string]interface{} {
	if maxAge >= TickerDiskCacheTTL {
		return params
	}
	res := maps.Clone(params)
	if res == nil {
		res = map[string]interface{}{}
	}
	res[banexg.ParamNoCache] = true
	return res
}

// FetchTicker is the venue's ticker of symbol, at most maxAge old (0 = current).
func FetchTicker(exchange banexg.Venue, symbol string, maxAge time.Duration, params map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	fetcher, err := Require[banexg.TickerFetcher](exchange)
	if err != nil {
		return nil, err
	}
	return fetcher.FetchTicker(symbol, freshParams(params, maxAge))
}

// FetchTickers is the venue's tickers of symbols (nil = all), at most maxAge old (0 = current).
func FetchTickers(exchange banexg.Venue, symbols []string, maxAge time.Duration, params map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	fetcher, err := Require[banexg.TickerFetcher](exchange)
	if err != nil {
		return nil, err
	}
	return fetcher.FetchTickers(symbols, freshParams(params, maxAge))
}
