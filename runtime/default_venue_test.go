package runtime

import (
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banexg"
)

func venueOf(id, marketType string) banexg.Venue {
	return &banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}}
}

func TestDefaultSymbolVenueIsCommonDataVenueOnly(t *testing.T) {
	if got := defaultSymbolVenue(exgmarket.MarketsOf(venueOf("alpha", banexg.MarketSpot))); got != "alpha" {
		t.Fatalf("one market default venue = %q, want alpha", got)
	}
	if got := defaultSymbolVenue(exgmarket.MarketsOf(venueOf("alpha", banexg.MarketSpot), venueOf("alpha", banexg.MarketLinear))); got != "alpha" {
		t.Fatalf("markets of one venue default venue = %q, want alpha", got)
	}
	if got := defaultSymbolVenue(exgmarket.MarketsOf(venueOf("alpha", banexg.MarketSpot), venueOf("beta", banexg.MarketLinear))); got != "" {
		t.Fatalf("markets of two venues default venue = %q, want none (no silent first-market pick)", got)
	}
	if got := defaultSymbolVenue(nil); got != "" {
		t.Fatalf("no markets default venue = %q, want none", got)
	}
}
