package ormtest

import (
	"github.com/banbox/banexg"
)

// MarketVenueForTest is marketVenue: a venue session with a fixed market table.
type MarketVenueForTest = MarketVenue

func NewMarketVenueForTest(id, marketType string, markets ...*banexg.Market) *MarketVenueForTest {
	return NewMarketVenue(id, marketType, markets...)
}

// Loads is how often the venue's market table was requested.
func (v *MarketVenue) Loads() int { return v.LoadsX }

var (
	CryptoSpotMarketForTest = CryptoSpotMarket
	CryptoPerpMarketForTest = CryptoPerpMarket
	StockMarketForTest      = StockAt
)
