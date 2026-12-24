// Package venuetest holds venue stand-ins for tests.
package venuetest

import (
	"time"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// cacheTTL is the life of an adapter's on-disk 24h ticker.
const cacheTTL = 30 * time.Minute

// CachingTickers is a venue that answers ticker requests the way an adapter with a disk cache does: an answer
// younger than 30 minutes is repeated unless the request carries banexg.ParamNoCache. Time is its own clock
// (Advance). Price is the venue's price now; bid and ask equal it.
type CachingTickers struct {
	banexg.Venue
	Symbol string
	Price  float64
	// Requests counts the requests that reached the venue.
	Requests int
	// Stamp is the venue's time of the quote carried by the tickers, 0 for none.
	Stamp int64

	elapsed, cachedAt time.Duration
	cached            float64
}

// NewCachingTickers serves symbol at price.
func NewCachingTickers(symbol string, price float64) *CachingTickers {
	return &CachingTickers{Symbol: symbol, Price: price}
}

// Advance moves the venue's clock.
func (c *CachingTickers) Advance(d time.Duration) { c.elapsed += d }

func (c *CachingTickers) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "fake"} }

func (c *CachingTickers) read(params map[string]interface{}) float64 {
	noCache, _ := params[banexg.ParamNoCache].(bool)
	if !noCache && c.cached > 0 && c.elapsed-c.cachedAt < cacheTTL {
		return c.cached
	}
	c.Requests++
	c.cached, c.cachedAt = c.Price, c.elapsed
	return c.cached
}

func (c *CachingTickers) ticker(params map[string]interface{}) *banexg.Ticker {
	price := c.read(params)
	return &banexg.Ticker{Symbol: c.Symbol, Last: price, Bid: price, Ask: price, TimeStamp: c.Stamp}
}

// FetchTicker serves the one instrument.
func (c *CachingTickers) FetchTicker(_ string, params map[string]interface{}) (*banexg.Ticker, *errs.Error) {
	return c.ticker(params), nil
}

// FetchTickers serves a list of the one instrument.
func (c *CachingTickers) FetchTickers(_ []string, params map[string]interface{}) ([]*banexg.Ticker, *errs.Error) {
	return []*banexg.Ticker{c.ticker(params)}, nil
}
