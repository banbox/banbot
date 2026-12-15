package venue

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// skewedVenue is a venue whose clock differs from the host's by skew (venue = host + skew). Its books carry its own
// clock; with measured it also reads that clock through the time endpoint.
type skewedVenue struct {
	banexg.Venue
	skew     time.Duration
	bookAge  time.Duration // how long ago (venue time) the book was stamped
	local    bool
	timeCall int
}

func (v *skewedVenue) venueNow() int64 { return time.Now().Add(v.skew).UnixMilli() }

func (v *skewedVenue) FetchOrderBook(string, int, map[string]any) (*banexg.OrderBook, *errs.Error) {
	book := depthBook(100)
	book.TimeStamp = v.venueNow() - v.bookAge.Milliseconds()
	book.LocalStamp = v.local
	if v.local {
		book.TimeStamp = time.Now().UnixMilli()
	}
	return book, nil
}

// clockedVenue adds the time endpoint.
type clockedVenue struct{ *skewedVenue }

func (v clockedVenue) FetchServerTime(map[string]any) (int64, *errs.Error) {
	v.skewedVenue.timeCall++
	return v.venueNow(), nil
}

func freshClock(t *testing.T) {
	t.Helper()
	venueClocks.Range(func(key, _ any) bool { venueClocks.Delete(key); return true })
}

// A host clock 4 s behind or 4 s ahead of the venue registers and reads quotes when the venue offers its clock.
func TestAccountDepthQuoteCorrectsAHostClockOffByTheMeasuredVenueOffset(t *testing.T) {
	for _, skew := range []time.Duration{4 * time.Second, -4 * time.Second} {
		freshClock(t)
		venue := clockedVenue{&skewedVenue{skew: skew}}
		for i := 0; i < 3; i++ {
			quote, err := readAccountDepthQuote(context.Background(), venue, "BTC/USDT:USDT", time.Second)
			if err != nil {
				t.Fatalf("skew %v: %v", skew, err)
			}
			if d := quote.AtMS - time.Now().UnixMilli(); d > 200 || d < -1000 {
				t.Fatalf("skew %v: the quote is observed %d ms from the host now, want it on the host clock", skew, d)
			}
		}
		if venue.timeCall != 1 {
			t.Fatalf("skew %v: the venue clock was read %d times, want one measurement for the three quotes", skew, venue.timeCall)
		}
	}
}

// A venue without a time endpoint cannot be corrected: a host clock behind it is a typed clock error that states
// the tolerance, and a host clock ahead of it makes the book stale.
func TestAccountDepthQuoteWithoutAVenueClockNamesTheSkew(t *testing.T) {
	freshClock(t)
	_, err := readAccountDepthQuote(context.Background(), &skewedVenue{skew: 4 * time.Second}, "BTC/USDT:USDT", time.Second)
	var skew *ClockSkewError
	if !errors.Is(err, ErrClockSkew) || !errors.As(err, &skew) || skew.OffsetMeasured || skew.ToleranceMS != accountClockSkewMS || skew.BookMS-skew.ReceivedMS < 3000 {
		t.Fatalf("err = %v (%+v)", err, skew)
	}
	if !strings.Contains(err.Error(), "tolerance 1000 ms") || !strings.Contains(err.Error(), "NTP") {
		t.Fatalf("message %q", err)
	}
	if _, err := readAccountDepthQuote(context.Background(), &skewedVenue{skew: -4 * time.Second}, "BTC/USDT:USDT", time.Second); err == nil || errors.Is(err, ErrClockSkew) {
		t.Fatalf("a book from a venue clock behind the host is stale, not a clock error: %v", err)
	}
}

// Correcting the clock does not accept a book that is genuinely stale or from the future.
func TestAccountDepthQuoteStillRefusesGenuinelyStaleAndFutureBooks(t *testing.T) {
	for name, tc := range map[string]struct {
		venue    *skewedVenue
		skewErr  bool
		measured bool
	}{
		"stale":  {&skewedVenue{skew: 4 * time.Second, bookAge: 5 * time.Second}, false, false},
		"future": {&skewedVenue{skew: 4 * time.Second, bookAge: -5 * time.Second}, true, true},
	} {
		freshClock(t)
		_, err := readAccountDepthQuote(context.Background(), clockedVenue{tc.venue}, "BTC/USDT:USDT", time.Second)
		var skew *ClockSkewError
		if err == nil || errors.Is(err, ErrClockSkew) != tc.skewErr {
			t.Fatalf("%s: err = %v", name, err)
		}
		if tc.skewErr && (!errors.As(err, &skew) || skew.OffsetMeasured != tc.measured || skew.OffsetMS < 3000) {
			t.Fatalf("%s: %+v", name, skew)
		}
	}
}

// A book the SDK stamped on the host clock (spot Binance: the answer has no timestamp) is judged as it is: it is
// never shifted by the venue offset.
func TestLocallyStampedBookIsNotShifted(t *testing.T) {
	freshClock(t)
	venue := clockedVenue{&skewedVenue{skew: 4 * time.Second, local: true}}
	if _, err := readAccountDepthQuote(context.Background(), venue, "BTC/USDT:USDT", time.Second); err != nil {
		t.Fatal(err)
	}
	if venue.timeCall != 0 {
		t.Fatalf("the venue clock was read for a locally stamped book")
	}
}
