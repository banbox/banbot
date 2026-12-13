package entry

import (
	"context"
	"errors"
	"sort"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// paperFundingPollEvery spaces the polls of the venue's funding rates. Venues settle funding every one to eight
// hours; the public rate endpoints are cheap, so one poll a minute bounds the lag of a settlement.
const paperFundingPollEvery = time.Minute

// paperFundingWarnEvery rate-limits the warning of a failing poll.
const paperFundingWarnEvery = 10 * time.Minute

// paperFundingFeed settles the funding of a dry_run account's perpetuals from the venue's published funding rates.
// A settlement becomes the same ledger.BookEvent the backtest settlement emits (ledger.SettleEmitter.ObserveFunding:
// id "fund:<instrument>:<ms>", Kind EventFunding, Rate, Price = mark), and the paper venue and the ledger both
// book it through ledger.Book's funding rule, so paper and backtest charge the same cash. The event id makes a
// repeated delivery a no-op. Settlements before the feed started are not caught up: the positions held then are
// unknown.
type paperFundingFeed struct {
	account string
	venue   string
	units   []venue.BanexgInstrument // the perpetual instruments of the account
	fetcher banexg.FundingFetcher
	// apply books one event on the venue and the ledger together; quote is the paper venue's visible mid price of
	// an instrument, the mark when the venue publishes none.
	apply func(ctx context.Context, ev ledger.BookEvent) error
	quote func(ctx context.Context, instrument string, nowMS int64) (dnum.Dec, bool)
	now   func() int64

	cursor   map[string]int64 // per ledger instrument: the last settlement time handled
	lastWarn int64
}

func newPaperFundingFeed(account, venueID string, units []venue.BanexgInstrument, fetcher banexg.FundingFetcher, now func() int64) *paperFundingFeed {
	f := &paperFundingFeed{account: account, venue: venueID, fetcher: fetcher, now: now, cursor: map[string]int64{}}
	start := now()
	for _, u := range units {
		if u.Instrument.HasPerpetualFunding() {
			f.units = append(f.units, u)
			f.cursor[u.Instrument.ID] = start
		}
	}
	return f
}

// paperFundingUnits are the perpetual instruments of an account's registration.
func paperFundingUnits(units []venue.BanexgInstrument) []venue.BanexgInstrument {
	var out []venue.BanexgInstrument
	for _, u := range units {
		if u.Instrument.HasPerpetualFunding() {
			out = append(out, u)
		}
	}
	return out
}

func (f *paperFundingFeed) warn(msg string, err error, symbol string) {
	now := f.now()
	if f.lastWarn != 0 && now-f.lastWarn < paperFundingWarnEvery.Milliseconds() {
		return
	}
	f.lastWarn = now
	log.Warn(msg, zap.String("account", f.account), zap.String("venue", f.venue), zap.String("symbol", symbol), zap.Error(err))
}

// poll settles every funding the venue has published since the last handled one. A failure leaves the cursor
// where it was: the next poll covers the same window again.
func (f *paperFundingFeed) poll(ctx context.Context) {
	for _, u := range f.units {
		if ctx.Err() != nil {
			return
		}
		f.pollUnit(ctx, u)
	}
}

func (f *paperFundingFeed) pollUnit(ctx context.Context, u venue.BanexgInstrument) {
	id := u.Instrument.ID
	rows, rerr := f.fetcher.FetchFundingRateHistory(u.Symbol, f.cursor[id]+1, 0, map[string]interface{}{banexg.ParamContext: ctx})
	if rerr != nil {
		f.warn("paper funding: the venue's funding-rate history cannot be read; retried at the next poll", rerr, u.Symbol)
		return
	}
	fresh := rows[:0:0]
	for _, r := range rows {
		if r != nil && r.Timestamp > f.cursor[id] {
			fresh = append(fresh, r)
		}
	}
	if len(fresh) == 0 {
		return
	}
	sort.Slice(fresh, func(i, j int) bool { return fresh[i].Timestamp < fresh[j].Timestamp })
	mark := f.mark(ctx, u)
	if !mark.IsPositive() {
		f.warn("paper funding: no mark price for a funding settlement; retried at the next poll", errors.New("mark price unavailable"), u.Symbol)
		return
	}
	for _, r := range fresh {
		if r.FundingRate != 0 { // a zero rate settles nothing (as SettleEmitter.ObserveFunding)
			ev := ledger.BookEvent{ID: ledger.FundingEventID(id, r.Timestamp), Kind: ledger.EventFunding, AtMS: r.Timestamp, Instrument: id,
				Rate: dnum.NewFromFloat(r.FundingRate), Price: mark}
			if err := f.apply(ctx, ev); err != nil && !errors.Is(err, ledger.ErrNotApplicable) {
				f.warn("paper funding: a funding settlement cannot be booked; retried at the next poll", err, u.Symbol)
				return
			}
		}
		f.cursor[id] = r.Timestamp
	}
}

// mark is the venue's mark price of the instrument, else the paper venue's visible mid.
func (f *paperFundingFeed) mark(ctx context.Context, u venue.BanexgInstrument) dnum.Dec {
	if cur, err := f.fetcher.FetchFundingRate(u.Symbol, map[string]interface{}{banexg.ParamContext: ctx}); err == nil && cur != nil && cur.MarkPrice > 0 {
		return dnum.NewFromFloat(cur.MarkPrice)
	}
	if f.quote != nil {
		if m, ok := f.quote(ctx, u.Instrument.ID, f.now()); ok && m.IsPositive() {
			return m
		}
	}
	return dnum.Zero
}

// run polls until ctx ends.
func (f *paperFundingFeed) run(ctx context.Context, every time.Duration) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
			f.poll(ctx)
		}
	}
}

// paperFundingMode is what a dry_run account's funding policy and venue make of its perpetuals.
type paperFundingMode int

const (
	paperFundingNone     paperFundingMode = iota // no perpetual: nothing to settle
	paperFundingZero                             // explicit-zero chosen by the user
	paperFundingFallback                         // venue-rate without a venue feed: zero, warned
	paperFundingFeedOn                           // venue-rate with a feed
)

// resolvePaperFunding decides the funding mode of a dry_run account. The fallback is never silent: it is logged.
func resolvePaperFunding(account, venueID, policy string, units []venue.BanexgInstrument, fetcher banexg.FundingFetcher) paperFundingMode {
	if len(paperFundingUnits(units)) == 0 {
		return paperFundingNone
	}
	switch {
	case policy == config.FundingExplicitZero:
		log.Info("paper funding: funding_policy explicit-zero, no funding is charged on the perpetuals of this dry_run account", zap.String("account", account))
		return paperFundingZero
	case fetcher == nil:
		log.Warn("paper funding: the venue has no funding-rate feed; perpetual funding falls back to zero (funding_policy venue-rate without a feed)",
			zap.String("account", account), zap.String("venue", venueID), zap.String("funding_policy", policy))
		return paperFundingFallback
	}
	log.Info("paper funding: settling the venue's funding rates on the paper account; settlements before this start are not caught up",
		zap.String("account", account), zap.String("venue", venueID))
	return paperFundingFeedOn
}

// startPaperFunding runs the funding feed of a dry_run account under the Hub's lifetime and returns its stop. The
// account's policy and the venue's capability decide (resolvePaperFunding); stop is nil when no feed runs.
func (s *hubSession) startPaperFunding(ctx context.Context, request ledger.AccountKey, c HubAccountConfig, exchange banexg.Venue) func() {
	fetcher, _ := exgvenue.Capability[banexg.FundingFetcher](exchange)
	if resolvePaperFunding(request.Account, exgvenue.VenueID(exchange), c.PaperFunding, c.Instruments, fetcher) != paperFundingFeedOn {
		return nil
	}
	feed := newPaperFundingFeed(request.Account, exgvenue.VenueID(exchange), c.Instruments, fetcher, func() int64 { return time.Now().UnixMilli() })
	feed.apply = func(ctx context.Context, ev ledger.BookEvent) error {
		borrow := s.account.Borrow()
		defer borrow.Release()
		_, err := borrow.ApplyBookEvent(ev)
		return err
	}
	feed.quote = func(ctx context.Context, id string, nowMS int64) (dnum.Dec, bool) {
		borrow := s.account.Borrow()
		defer borrow.Release()
		q, err := borrow.VisibleQuote(ctx, id, nowMS)
		if err != nil || !q.Bid.IsPositive() || !q.Ask.IsPositive() {
			return dnum.Zero, false
		}
		return q.Bid.Add(q.Ask).Div(dnum.NewFromInt(2)), true
	}
	feedCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	goroutine.Go(feedCtx, "entry.paperFundingFeed", func() { defer close(done); feed.run(feedCtx, paperFundingPollEvery) })
	return func() { stop(); <-done }
}
