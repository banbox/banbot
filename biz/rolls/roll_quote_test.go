package rolls

import (
	"testing"
	"time"

	"github.com/banbox/banbot/exg/venue/venuetest"
)

// The price of a contract prices its close order: it is read from the venue each time, neither kept for the
// trading day nor taken from the adapter's ticker cache.
func TestRollVenuePriceIsCurrent(t *testing.T) {
	venue := venuetest.NewCachingTickers("ag2404", 5000)
	b := &RollBook{limits: map[string]rollLimitCacheRecord{}}
	if _, _, last := b.venueQuote(venue, "ag2404", 20300306, true); last != 5000 {
		t.Fatalf("last = %v", last)
	}
	venue.Price = 4800
	venue.Advance(time.Minute)
	if _, _, last := b.venueQuote(venue, "ag2404", 20300306, true); last != 4800 {
		t.Fatalf("a minute later last = %v, want 4800", last)
	}
	// the band is the day's: with no price wanted the venue is not asked again
	asked := venue.Requests
	b.venueQuote(venue, "ag2404", 20300306, false)
	if venue.Requests != asked {
		t.Fatalf("band asked again: %d requests", venue.Requests-asked)
	}
}
