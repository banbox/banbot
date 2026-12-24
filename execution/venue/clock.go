package venue

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/internal/botstatus"
	"github.com/banbox/banbot/internal/startfail"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// The venue clock. A book's timestamp is the venue's own clock reading (OrderBook.LocalStamp false); judging it
// against the host's wall clock fails on every book when the host clock is off by more than the tolerance. When
// the venue offers a time endpoint (banexg.ServerClockFetcher) the offset venue - host is measured around one
// request and the stamp is put on the host clock before it is judged; venues without the capability, and books
// the SDK stamped on the host clock, are judged as they are. The offset is re-measured every venueClockTTL and
// at once when a corrected book is still off by more than the tolerance (a host clock that drifts or was set), so
// a constant offset of any size up to venueClockMaxOffsetMS is tolerated. A failed measurement keeps the last one.
const (
	venueClockTTL    = time.Minute
	venueClockRetry  = 30 * time.Second // while no measurement ever succeeded
	venueClockResync = 2 * time.Second  // at least this between measurements forced by a book that is off
	// venueClockMaxOffsetMS is the largest offset that is corrected: beyond it the host clock is broken, and
	// entries stay refused until it is synchronised.
	venueClockMaxOffsetMS = 60_000
)

// ErrClockSkew matches a ClockSkewError: the host clock and the venue clock differ by more than the tolerance.
var ErrClockSkew = startfail.Sentinel("clock_skew", "execution: host clock differs from the venue clock")

// ClockSkewError reports a book whose stamp cannot be reconciled with the host clock. It is a transient data
// fault (ErrAccountQuoteNotVisible): the book is dropped and read again, and new entries wait.
type ClockSkewError struct {
	// BookMS and ReceivedMS are the book stamp (on the host clock when the offset was applied) and the receive time.
	BookMS, ReceivedMS int64
	// OffsetMS is the measured venue clock minus the host clock; OffsetMeasured is false when the venue offers no
	// time endpoint or no measurement succeeded.
	OffsetMS       int64
	OffsetMeasured bool
	ToleranceMS    int64
}

func (e *ClockSkewError) Error() string {
	switch {
	case e.OffsetMeasured && max(e.OffsetMS, -e.OffsetMS) > venueClockMaxOffsetMS:
		return fmt.Sprintf("execution: the host clock is %d ms away from the venue clock (at most %d ms is corrected): synchronise the host clock (NTP)", e.OffsetMS, venueClockMaxOffsetMS)
	case e.OffsetMeasured:
		return fmt.Sprintf("execution: venue book is %d ms ahead of the receive time after correcting the measured venue clock offset of %d ms (tolerance %d ms): the host clock is drifting or the venue clock jumps; synchronise the host clock (NTP)", e.BookMS-e.ReceivedMS, e.OffsetMS, e.ToleranceMS)
	}
	return fmt.Sprintf("execution: venue book is %d ms ahead of the host clock (tolerance %d ms) and the venue clock offset could not be measured: synchronise the host clock (NTP)", e.BookMS-e.ReceivedMS, e.ToleranceMS)
}

func (e *ClockSkewError) Is(target error) bool {
	return target == ErrClockSkew || target == accountpkg.ErrAccountQuoteNotVisible
}

type venueClock struct {
	mu       sync.Mutex
	offsetMS int64
	known    bool
	at       time.Time // the last attempt
	skewed   bool      // the clock condition is reported
}

// offset returns the venue clock minus the host clock, re-measuring when the held value is older than
// venueClockTTL; resync asks for a new measurement now (at most one per venueClockResync).
func (c *venueClock) offset(ctx context.Context, exchange banexg.Venue, resync bool) (int64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	wait := venueClockTTL
	switch {
	case resync:
		wait = venueClockResync
	case !c.known:
		wait = venueClockRetry
	}
	if !c.at.IsZero() && wallNow().Sub(c.at) < wait {
		return c.offsetMS, c.known
	}
	c.at = wallNow()
	fetcher, err := exgvenue.Require[banexg.ServerClockFetcher](exchange)
	if err != nil {
		c.at = wallNow().Add(venueClockTTL) // the venue has no clock endpoint: do not look again
		return 0, false
	}
	before := wallNow()
	venueMS, fetchErr := fetcher.FetchServerTime(map[string]any{banexg.ParamContext: ctx, banexg.ParamRetry: 0})
	after := wallNow()
	if fetchErr == nil && venueMS > 0 {
		// the venue read its clock about half a round trip after the request left
		c.offsetMS = venueMS - (before.UnixMilli()+after.UnixMilli())/2
		c.known = true
	}
	return c.offsetMS, c.known
}

// report raises the clock condition of this process once per episode and clears it when a book passes again.
func (c *venueClock) report(skew *ClockSkewError) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if skew != nil && !c.skewed {
		log.Error("account quotes are refused: clock skew", zap.Error(skew))
		botstatus.Set(botstatus.HubDegraded, "clock", "degraded: new entries are refused; "+skew.Error(),
			map[string]any{"what": "clock"})
	} else if skew == nil && c.skewed {
		botstatus.Clear(botstatus.HubDegraded, "clock")
	}
	c.skewed = skew != nil
}

// bookOnHostClock returns the book with its venue stamp put on the host clock, with the offset that was applied.
// A book stamped by the SDK on the host clock, or a venue without a measurable clock, is returned as it is, as is
// one whose offset is beyond venueClockMaxOffsetMS.
func bookOnHostClock(ctx context.Context, exchange banexg.Venue, clock *venueClock, book *banexg.OrderBook) (*banexg.OrderBook, int64, bool) {
	if book == nil || book.LocalStamp || book.TimeStamp <= 0 {
		return book, 0, false
	}
	received := wallNow().UnixMilli()
	offset, ok := clock.offset(ctx, exchange, false)
	if age := received - (book.TimeStamp - offset); age > accountClockSkewMS || age < -accountClockSkewMS {
		offset, ok = clock.offset(ctx, exchange, true)
	}
	if ok && max(offset, -offset) > venueClockMaxOffsetMS {
		clock.report(&ClockSkewError{OffsetMS: offset, OffsetMeasured: true, ToleranceMS: accountClockSkewMS})
		return book, offset, true
	}
	shifted := *book
	if ok {
		shifted.TimeStamp -= offset
	}
	if ahead := shifted.TimeStamp - received; ahead > accountClockSkewMS {
		clock.report(&ClockSkewError{BookMS: shifted.TimeStamp, ReceivedMS: received, OffsetMS: offset, OffsetMeasured: ok, ToleranceMS: accountClockSkewMS})
	} else {
		clock.report(nil)
	}
	return &shifted, offset, ok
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
// than the receive time plus the tolerance, else the cause as a transient data fault.
func staleBookError(book *banexg.OrderBook, received, offset int64, measured bool, cause string) error {
	if book != nil && book.TimeStamp > received+accountClockSkewMS {
		return withClockOffset(&ClockSkewError{BookMS: book.TimeStamp, ReceivedMS: received, ToleranceMS: accountClockSkewMS}, offset, measured)
	}
	return fmt.Errorf("%w: %s", accountpkg.ErrAccountQuoteNotVisible, cause)
}

// ClockToleranceMS is the host/venue clock difference an account quote tolerates (a book from a venue clock
// further ahead of the host than this is refused when the offset cannot be measured).
const ClockToleranceMS = accountClockSkewMS

// MeasureClockOffset reads the venue clock through banexg.ServerClockFetcher and returns the venue clock minus the
// host clock in milliseconds; ok is false when the venue offers no time endpoint or the read failed.
func MeasureClockOffset(ctx context.Context, exchange banexg.Venue) (offsetMS int64, ok bool) {
	return new(venueClock).offset(ctx, exchange, false)
}

// StartRefusal implements startfail.Refusal.
func (e *ClockSkewError) StartRefusal() (string, map[string]any) { return "clock_skew", nil }
