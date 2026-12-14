package market

import (
	"slices"
	"testing"

	"github.com/banbox/banexg"
)

// The market types an account check covers are a banexg fact of the venue, not a table kept here.
func TestAccountMarketTypesComeFromTheVenue(t *testing.T) {
	if got := AccountMarketTypes("binance"); !slices.Contains(got, banexg.MarketSpot) || !slices.Contains(got, banexg.MarketLinear) || slices.Contains(got, banexg.MarketOption) {
		t.Fatalf("binance: %v", got)
	}
	if got := AccountMarketTypes("no_such_venue"); got != nil {
		t.Fatalf("unknown venue: %v", got)
	}
}
