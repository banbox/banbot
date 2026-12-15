package venue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banexg"
)

// The venue clock. A book's timestamp is the venue's own clock reading (OrderBook.LocalStamp false); judging it
// against the host's wall clock fails on every book when the host clock drifts by more than the tolerance. When
// the venue offers a time endpoint (banexg.ServerClockFetcher) the offset venue - host is measured around one
// request and the stamp is put on the host clock before it is judged; venues without the capability, and books
// the SDK stamped on the host clock, are judged as they are. The offset is re-measured every venueClockTTL.
const (
	venueClockTTL   = 5 * time.Minute
	venueClockRetry = 30 * time.Second
)

// ErrClockSkew matches a ClockSkewError: the host clock and the venue clock differ by more than the tolerance.
var ErrClockSkew = errors.New("execution: host clock differs from the venue clock")

// ClockSkewError reports a book stamped later than the receive time plus the tolerance: after the measured venue
// offset was applied when OffsetMeasured, else against the raw host clock.
type ClockSkewError struct {
	// BookMS and ReceivedMS are the book stamp (on the host clock when the offset was applied) and the receive time.
	BookMS, ReceivedMS int64
	// OffsetMS is the measured venue clock minus the host clock; OffsetMeasured is false when the venue offers no
	// time endpoint or the measurement failed.
	OffsetMS       int64
	OffsetMeasured bool
	ToleranceMS    int64
}

func (e *ClockSkewError) Error() string {
	if e.OffsetMeasured {
		return fmt.Sprintf("execution: venue book is %d ms ahead of the receive time after correcting the measured venue clock offset of %d ms (tolerance %d ms): the host clock changed or the venue clock jumps; synchronise the host clock", e.BookMS-e.ReceivedMS, e.OffsetMS, e.ToleranceMS)
	}
	return fmt.Sprintf("execution: venue book is %d ms ahead of the host clock (tolerance %d ms) and the venue offers no clock endpoint to correct it: the host clock is behind the venue, synchronise it (NTP)", e.BookMS-e.ReceivedMS, e.ToleranceMS)
}

func (e *ClockSkewError) Is(target error) bool { return target == ErrClockSkew }

type venueClock struct {
	mu       sync.Mutex
	offsetMS int64
	known    bool
	at       time.Time // the last attempt
}

var venueClocks sync.Map // banexg.Venue -> *venueClock

// offset returns the venue clock minus the host clock, re-measuring when the held value is older than
// venueClockTTL (a failed measurement is retried after venueClockRetry and meanwhile leaves the offset unknown).
func (c *venueClock) offset(ctx context.Context, exchange banexg.Venue) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	wait := venueClockTTL
	if !c.known {
		wait = venueClockRetry
	}
	if !c.at.IsZero() && wallNow().Sub(c.at) < wait {
		return c.offsetMS, c.known
	}
	c.at = wallNow()
	fetcher, err := exgvenue.Require[banexg.ServerClockFetcher](exchange)
	if err != nil {
		c.known = false
		c.at = wallNow().Add(venueClockTTL) // the venue has no clock endpoint: do not look again
		return 0, false
	}
	before := wallNow()
	venueMS, fetchErr := fetcher.FetchServerTime(map[string]any{banexg.ParamContext: ctx, banexg.ParamRetry: 0})
	after := wallNow()
	if fetchErr != nil || venueMS <= 0 {
		c.known = false
		return 0, false
	}
	// the venue read its clock about half a round trip after the request left
	c.offsetMS = venueMS - (before.UnixMilli()+after.UnixMilli())/2
	c.known = true
	return c.offsetMS, true
}

func clockOf(exchange banexg.Venue) *venueClock {
	if known, ok := venueClocks.Load(exchange); ok {
		return known.(*venueClock)
	}
	known, _ := venueClocks.LoadOrStore(exchange, &venueClock{})
	return known.(*venueClock)
}

// bookOnHostClock returns the book with its venue stamp put on the host clock, with the offset that was applied.
// A book stamped by the SDK on the host clock, or a venue without a measurable clock, is returned as it is.
func bookOnHostClock(ctx context.Context, exchange banexg.Venue, book *banexg.OrderBook) (*banexg.OrderBook, int64, bool) {
	if book == nil || book.LocalStamp || book.TimeStamp <= 0 {
		return book, 0, false
	}
	offset, ok := clockOf(exchange).offset(ctx, exchange)
	if !ok {
		return book, 0, false
	}
	shifted := *book
	shifted.TimeStamp -= offset
	return &shifted, offset, true
}

// withClockOffset completes a ClockSkewError found while judging a book with the offset that was applied to it.
func withClockOffset(err error, offset int64, measured bool) error {
	var skew *ClockSkewError
	if errors.As(err, &skew) {
		skew.OffsetMS, skew.OffsetMeasured = offset, measured
	}
	return err
}

// staleBookError is the refusal of a book judged not fresh: a typed ClockSkewError when the book is stamped later
// than the receive time plus the tolerance, else the plain cause.
func staleBookError(book *banexg.OrderBook, received, offset int64, measured bool, cause string) error {
	if book != nil && book.TimeStamp > received+accountClockSkewMS {
		return withClockOffset(&ClockSkewError{BookMS: book.TimeStamp, ReceivedMS: received, ToleranceMS: accountClockSkewMS}, offset, measured)
	}
	return errors.New(cause)
}

// ClockToleranceMS is the host/venue clock difference an account quote tolerates (a book from a venue clock
// further ahead of the host than this is refused when the offset cannot be measured).
const ClockToleranceMS = accountClockSkewMS

// MeasureClockOffset reads the venue clock through banexg.ServerClockFetcher and returns the venue clock minus the
// host clock in milliseconds; ok is false when the venue offers no time endpoint or the read failed.
func MeasureClockOffset(ctx context.Context, exchange banexg.Venue) (offsetMS int64, ok bool) {
	return clockOf(exchange).offset(ctx, exchange)
}
