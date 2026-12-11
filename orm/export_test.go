package orm

import (
	"testing"

	"github.com/banbox/banexg"
)

// Test doubles of this package for its external tests (package orm_test), which may import the packages that
// build on orm.

// MarketVenueForTest is marketVenue: a venue session with a fixed market table.
type MarketVenueForTest = marketVenue

func NewMarketVenueForTest(id, marketType string, markets ...*banexg.Market) *MarketVenueForTest {
	return newMarketVenue(id, marketType, markets...)
}

// Loads is how often the venue's market table was requested.
func (v *marketVenue) Loads() int { return v.loads }

var (
	CryptoSpotMarketForTest = cryptoSpotMarket
	CryptoPerpMarketForTest = cryptoPerpMarket
	StockMarketForTest      = stockAt
)

// NewMemCatalogForTest is a catalog on an in-memory instrument master (PostgreSQL or QuestDB semantics).
func NewMemCatalogForTest(t *testing.T, quest bool) *Catalog {
	catalog, _ := newMemCatalog(t, quest, "")
	return catalog
}
