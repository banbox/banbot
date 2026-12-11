package runtime

import (
	"testing"

	"github.com/banbox/banbot/exg"
	"github.com/banbox/banexg"
)

func venueOf(id, marketType string) banexg.BanExchange {
	return exg.AsBanExchange(&banexg.Exchange{ExgInfo: &banexg.ExgInfo{ID: id, MarketType: marketType}})
}

func TestDefaultSymbolVenueIsCommonDataVenueOnly(t *testing.T) {
	if got := defaultSymbolVenue(exg.MarketsOf(venueOf("alpha", banexg.MarketSpot))); got != "alpha" {
		t.Fatalf("one market default venue = %q, want alpha", got)
	}
	if got := defaultSymbolVenue(exg.MarketsOf(venueOf("alpha", banexg.MarketSpot), venueOf("alpha", banexg.MarketLinear))); got != "alpha" {
		t.Fatalf("markets of one venue default venue = %q, want alpha", got)
	}
	if got := defaultSymbolVenue(exg.MarketsOf(venueOf("alpha", banexg.MarketSpot), venueOf("beta", banexg.MarketLinear))); got != "" {
		t.Fatalf("markets of two venues default venue = %q, want none (no silent first-market pick)", got)
	}
	if got := defaultSymbolVenue(nil); got != "" {
		t.Fatalf("no markets default venue = %q, want none", got)
	}
}
