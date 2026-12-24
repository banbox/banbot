package marketstate

import (
	"testing"
	"time"

	"github.com/banbox/banbot/exg/venue/venuetest"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
)

// A refresh stamps the prices with the refresh time, so it must not be answered from the adapter's ticker cache.
func TestPriceRefreshReadsPastTheTickerCache(t *testing.T) {
	btc := &orm.Instrument{ID: 7, Scope: "fake", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	symbols := catalog.NewCatalogForVenue("fake")
	if err := symbols.SetInstruments([]*orm.Instrument{btc}); err != nil {
		t.Fatal(err)
	}
	venue, prices := venuetest.NewCachingTickers("BTC/USDT", 100), NewPriceState()
	for _, step := range []struct {
		nowMS int64
		price float64
	}{{10_000, 100}, {20 * 60_000, 80}} {
		venue.Price = step.price
		venue.Advance(20 * time.Minute)
		if err := prices.RefreshLatestPriceAt(step.nowMS, venue, symbols, btc); err != nil {
			t.Fatal(err)
		}
		if got := prices.GetPriceSafeExpAt(step.nowMS, btc.ID, "", PriceExpireMS); got != step.price {
			t.Fatalf("price at %d = %v, want %v", step.nowMS, got, step.price)
		}
		// within the cache's life: a later refresh still sees the venue
		venue.Price = step.price + 1
		venue.Advance(time.Minute)
		if err := prices.RefreshLatestPriceAt(step.nowMS+60_000, venue, symbols, btc); err != nil {
			t.Fatal(err)
		}
		if got := prices.GetPriceSafeExpAt(step.nowMS+60_000, btc.ID, "", PriceExpireMS); got != step.price+1 {
			t.Fatalf("price a minute later = %v, want %v", got, step.price+1)
		}
	}
}

// A ticker that carries the venue's time of its quote is recorded with that time, so an old quote does not pass
// for a fresh one because it was just fetched.
func TestPriceRefreshKeepsTheVenueTime(t *testing.T) {
	btc := &orm.Instrument{ID: 7, Scope: "fake", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	symbols := catalog.NewCatalogForVenue("fake")
	if err := symbols.SetInstruments([]*orm.Instrument{btc}); err != nil {
		t.Fatal(err)
	}
	venue, prices := venuetest.NewCachingTickers("BTC/USDT", 100), NewPriceState()
	now := int64(10_000_000)
	venue.Stamp = now - 2*PriceExpireMS
	if err := prices.RefreshLatestPriceAt(now, venue, symbols, btc); err == nil {
		t.Fatal("a two-minute-old quote passed as current")
	}
	if price, at := prices.LastKnownAt(btc.ID); price != 100 || at != venue.Stamp {
		t.Fatalf("recorded %v at %d, want the venue time %d", price, at, venue.Stamp)
	}
}
