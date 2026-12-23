package venue_test

import (
	"testing"
	"time"

	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/exg/venue/venuetest"
	"github.com/banbox/banexg"
)

// The adapter keeps a 24h ticker on disk for TickerDiskCacheTTL: a caller that states a shorter maximum age
// must never be handed an answer older than it.
func TestTickerFetchesHonourMaxAge(t *testing.T) {
	fake := venuetest.NewCachingTickers("X", 100)
	read := func(maxAge time.Duration) (float64, float64, float64) {
		one, err := exgvenue.FetchTicker(fake, "X", maxAge, nil)
		if err != nil {
			t.Fatal(err)
		}
		all, err := exgvenue.FetchTickers(fake, nil, maxAge, map[string]interface{}{banexg.ParamQuoteOnly: true})
		if err != nil {
			t.Fatal(err)
		}
		last, err := exgvenue.FetchLastPrices(fake, nil, maxAge, nil)
		if err != nil {
			t.Fatal(err)
		}
		return one.Last, all[0].Last, last[0].Price
	}
	read(exgvenue.TickerDiskCacheTTL) // fills the disk cache
	fake.Price = 90
	fake.Advance(29 * time.Minute)
	if a, b, c := read(exgvenue.TickerDiskCacheTTL); a != 100 || b != 100 || c != 100 {
		t.Fatalf("a caller that accepts the cache's age is served from it: %v %v %v", a, b, c)
	}
	for _, maxAge := range []time.Duration{0, time.Second, time.Minute, 29 * time.Minute} {
		if a, b, c := read(maxAge); a != 90 || b != 90 || c != 90 {
			t.Fatalf("maxAge %v was served a cached price: %v %v %v", maxAge, a, b, c)
		}
	}
}

// The caller's parameter map is not changed.
func TestTickerFetchKeepsCallerParams(t *testing.T) {
	fake := venuetest.NewCachingTickers("X", 100)
	params := map[string]interface{}{banexg.ParamQuoteOnly: true}
	if _, err := exgvenue.FetchTickers(fake, nil, time.Second, params); err != nil {
		t.Fatal(err)
	}
	if len(params) != 1 {
		t.Fatalf("params changed: %v", params)
	}
}
