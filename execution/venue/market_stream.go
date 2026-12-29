package venue

import (
	"context"
	"errors"
	"fmt"

	"sync"
	"sync/atomic"
	"time"

	accountpkg "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// AccountMarketStream belongs to the account host, not a strategy or socket.
// Quotes and paper fills continue advancing after a requesting robot leaves.
type AccountMarketStream struct {
	cancel context.CancelFunc
	done   chan struct{}
	mu     sync.Mutex
	err    error
}

func (s *AccountMarketStream) Close() error {
	s.cancel()
	<-s.done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

func (s *AccountMarketStream) Err() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err
}

// indexMarketUnits validates the stream units and returns them by symbol plus the instrument and symbol
// lists in unit order. Symbols and instrument IDs must be unique and non-empty.
func indexMarketUnits(units []BanexgInstrument) (bySymbol map[string]ledger.Instrument, instruments []ledger.Instrument, symbols []string, err error) {
	bySymbol = make(map[string]ledger.Instrument, len(units))
	ids := make(map[string]bool, len(units))
	for _, unit := range units {
		if err := unit.Instrument.Validate(); err != nil {
			return nil, nil, nil, err
		}
		if unit.Symbol == "" || bySymbol[unit.Symbol].ID != "" || ids[unit.Instrument.ID] {
			return nil, nil, nil, errors.New("execution: duplicate or empty market stream symbol")
		}
		bySymbol[unit.Symbol] = unit.Instrument.Clone()
		ids[unit.Instrument.ID] = true
		instruments = append(instruments, unit.Instrument.Clone())
		symbols = append(symbols, unit.Symbol)
	}
	return bySymbol, instruments, symbols, nil
}

// depthReadError keeps the venue's typed error reachable, so a rate limit or network failure stays a
// transient read (account unready) instead of freezing the account; the text omits the venue error's stack.
type depthReadError struct{ cause *errs.Error }

func (e *depthReadError) Error() string {
	return "execution: account depth snapshot unavailable: " + e.cause.Short()
}

// Is reports the failure as "no fresh quote": the caller waits and reads again.
func (e *depthReadError) Is(target error) bool { return target == accountpkg.ErrAccountQuoteNotVisible }

func (e *depthReadError) Unwrap() error {
	if cause := e.cause; cause != nil {
		return cause
	}
	return nil
}

// readAccountDepthQuote reads one owned REST depth snapshot as a visible quote.
// The SDK reuses websocket book pointers and mutates their timestamp without a snapshot lock. Use them
// only as identity wake-ups; REST returns an owned normalized snapshot. Never read mutable websocket
// prices here.
func readAccountDepthQuote(ctx context.Context, exchange banexg.Venue, clock *venueClock, symbol string, ttl time.Duration) (ledger.VisibleQuote, error) {
	readCtx, done := context.WithTimeout(ctx, min(ttl, 15*time.Second))
	defer done()
	fetcher, err := exgvenue.Require[banexg.OrderBookFetcher](exchange)
	if err != nil {
		return ledger.VisibleQuote{}, errors.New("execution: account depth snapshot unavailable")
	}
	book, err := fetcher.FetchOrderBook(symbol, accountQuoteDepthLevels, map[string]any{banexg.ParamContext: readCtx, banexg.ParamRetry: 0})
	if err != nil && err.Code == errs.CodeParamInvalid {
		// The venue does not offer the small depth: use the SDK default.
		book, err = fetcher.FetchOrderBook(symbol, 0, map[string]any{banexg.ParamContext: readCtx, banexg.ParamRetry: 0})
	}
	if err != nil {
		// the depth endpoint is public: its failure text carries no credential and is what an operator needs
		return ledger.VisibleQuote{}, &depthReadError{cause: err}
	}
	if book == nil || book.Symbol != symbol {
		return ledger.VisibleQuote{}, errors.New("execution: account depth snapshot identity mismatch")
	}
	hostBook, offset, measured := bookOnHostClock(readCtx, exchange, clock, book)
	quote, quoteErr := accountBookQuote(hostBook, wallNow().UnixMilli(), ttl)
	return quote, withClockOffset(quoteErr, offset, measured)
}

// accountQuoteProvider serves the latest per-instrument quote under mu while it is within its TTL (one failed
// refresh does not withdraw it), else the instrument's recorded source failure, and refuses stale quotes.
func accountQuoteProvider(ctx context.Context, mu *sync.RWMutex, quotes map[string]ledger.VisibleQuote, sourceErrors map[string]error) func(context.Context, string, int64) (ledger.VisibleQuote, error) {
	return func(caller context.Context, id string, now int64) (ledger.VisibleQuote, error) {
		if err := caller.Err(); err != nil {
			return ledger.VisibleQuote{}, err
		}
		if err := ctx.Err(); err != nil {
			return ledger.VisibleQuote{}, err
		}
		mu.RLock()
		q, ok := quotes[id]
		failed := sourceErrors[id]
		mu.RUnlock()
		if !ok || q.ValidUntilMS <= now {
			if failed != nil {
				return ledger.VisibleQuote{}, failed
			}
			return ledger.VisibleQuote{}, fmt.Errorf("%w: %s", accountpkg.ErrAccountQuoteNotVisible, id)
		}
		return q, nil
	}
}

// StartBanexgMarketStream uses only the SDK's normalized depth subscription.
// Its exchange must be account-owned: closing it is the host's responsibility.
// validate runs after quote registration but before any execution worker starts.
// activate starts private reporting only after market subscription succeeds.
func StartBanexgMarketStream(parent context.Context, account *accountpkg.SharedAccount, exchange banexg.Venue, units []BanexgInstrument, ttl time.Duration, validate, activate func(*accountpkg.SharedAccountBorrow) error) (*AccountMarketStream, error) {
	if parent == nil || account == nil || exchange == nil || len(units) == 0 || ttl <= 0 {
		return nil, errors.New("execution: account market stream needs an owner, exchange, units and positive TTL")
	}
	ctx, cancel := context.WithCancel(parent)
	bySymbol, instruments, symbols, err := indexMarketUnits(units)
	if err != nil {
		cancel()
		return nil, err
	}
	run := &marketRun{
		ctx: ctx, cancel: cancel, account: account, exchange: exchange, units: units, ttl: ttl,
		bySymbol: bySymbol, symbols: symbols,
		quotes: map[string]ledger.VisibleQuote{}, sourceErrors: map[string]error{},
		borrow: account.Borrow(),
	}
	stream, err := run.start(instruments, validate, activate)
	if err != nil {
		run.borrow.Release()
		cancel()
		return nil, err
	}
	return stream, nil
}

// marketRun is the state one account market stream shares between its start-up, per-symbol refresh workers
// and subscription supervisor: the latest quote and the recorded source failure of each instrument, both
// guarded by mu.
type marketRun struct {
	ctx      context.Context
	cancel   context.CancelFunc
	account  *accountpkg.SharedAccount
	borrow   *accountpkg.SharedAccountBorrow
	exchange banexg.Venue
	units    []BanexgInstrument
	ttl      time.Duration
	bySymbol map[string]ledger.Instrument
	symbols  []string

	mu           sync.RWMutex
	quotes       map[string]ledger.VisibleQuote
	sourceErrors map[string]error

	clock venueClock // the venue clock offset of this stream's exchange
	// pausedUntil (host unix ms) holds every depth refresh back while the venue rate limits them.
	pausedUntil atomic.Int64
	stream      *AccountMarketStream
	wake        map[string]chan struct{}
	workers     sync.WaitGroup
}

func (r *marketRun) readQuote(symbol string) (ledger.VisibleQuote, error) {
	return readAccountDepthQuote(r.ctx, r.exchange, &r.clock, symbol, r.ttl)
}

// start seeds one REST quote per unit, registers the quote provider, runs validate, subscribes to depth and
// runs activate; only then do the refresh workers and the subscription supervisor start. The caller releases
// the borrow and cancels on error.
func (r *marketRun) start(instruments []ledger.Instrument, validate, activate func(*accountpkg.SharedAccountBorrow) error) (*AccountMarketStream, error) {
	for _, unit := range r.units {
		var q ledger.VisibleQuote
		err := retryStart(r.ctx, func() error {
			return accountpkg.StartupRetry.Do(r.ctx, "account depth "+unit.Symbol, func() (err error) {
				q, err = r.readQuote(unit.Symbol)
				return err
			})
		})
		if err != nil {
			return nil, err
		}
		r.quotes[unit.Instrument.ID] = q
	}
	if err := r.borrow.RegisterAccountQuotes(instruments, accountQuoteProvider(r.ctx, &r.mu, r.quotes, r.sourceErrors), func() int64 { return wallNow().UnixMilli() }); err != nil {
		return nil, err
	}
	if validate != nil {
		if err := validate(r.borrow); err != nil {
			return nil, err
		}
	}
	var updates chan *banexg.OrderBook
	err := retryStart(r.ctx, func() error {
		watchErr := accountpkg.StartupRetry.DoVenue(r.ctx, "account depth subscription", func() (err *errs.Error) {
			updates, err = watchAccountDepth(r.exchange, r.symbols, r.ctx)
			return err
		})
		switch {
		case watchErr != nil:
			return fmt.Errorf("execution: account depth subscription unavailable: %w", watchErr)
		case updates == nil:
			return errors.New("execution: account depth subscription unavailable")
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if activate != nil {
		if err := activate(r.borrow); err != nil {
			return nil, err
		}
	}
	r.stream = &AccountMarketStream{cancel: r.cancel, done: make(chan struct{})}
	// Each symbol refreshes independently. Websocket messages are identity
	// wake-ups only; the SDK does not yet expose immutable price-path events.
	r.wake = make(map[string]chan struct{}, len(r.symbols))
	for _, symbol := range r.symbols {
		r.wake[symbol] = make(chan struct{}, 1)
	}
	for _, symbol := range r.symbols {
		r.workers.Add(1)
		goroutine.Go(r.ctx, "venue.marketRun.start", func() { r.refreshLoop(symbol) })
	}
	goroutine.Go(r.ctx, "venue.marketRun.start#2", func() { r.supervise(updates) })
	return r.stream, nil
}

// startRetryDelays are the waits between the attempts of one start-up market data call (a depth snapshot, the
// depth subscription): a restart must ride out a short network failure, because a robot that stays down leaves
// its software stops unwatched.
var startRetryDelays = []time.Duration{500 * time.Millisecond, time.Second, 2 * time.Second, 4 * time.Second}

// retryStart runs call until it succeeds, waiting startRetryDelays between attempts, and returns the last error
// once they are used up or ctx ends. A rate limit is returned at once: account.StartupRetry already waited it
// out inside call.
func retryStart(ctx context.Context, call func() error) error {
	for attempt := 1; ; attempt++ {
		err := call()
		if err == nil {
			return nil
		}
		if exgvenue.RateLimitPause(err) > 0 {
			return err
		}
		if ctx.Err() != nil || attempt > len(startRetryDelays) {
			return fmt.Errorf("%w (%d attempts)", err, attempt)
		}
		log.Warn("account market start-up call failed, retrying", zap.Int("attempt", attempt), zap.Error(err))
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w (%d attempts, start cancelled)", err, attempt)
		case <-time.After(startRetryDelays[attempt-1]):
		}
	}
}

// setFailure records (or with a nil cause clears) the source failure of an instrument and republishes the joined
// failures as the stream's error. The held quote stays until its TTL ends.
func (r *marketRun) setFailure(id string, cause error) {
	r.mu.Lock()
	if cause != nil {
		r.sourceErrors[id] = cause
	} else {
		delete(r.sourceErrors, id)
	}
	var failures []error
	for _, err := range r.sourceErrors {
		failures = append(failures, err)
	}
	r.stream.mu.Lock()
	r.stream.err = errors.Join(failures...)
	r.stream.mu.Unlock()
	r.mu.Unlock()
}

// refreshLoop refreshes one symbol's quote on every tick or websocket wake-up until the stream ends.
func (r *marketRun) refreshLoop(symbol string) {
	defer r.workers.Done()
	ticker := time.NewTicker(max(time.Nanosecond, min(r.ttl/2, time.Second)))
	defer ticker.Stop()
	unit := r.bySymbol[symbol]
	var lastRead time.Time
	for {
		select {
		case <-r.ctx.Done():
			return
		case <-ticker.C:
		case <-r.wake[symbol]:
		}
		// Websocket depth wakes arrive every ~100ms; without a floor the
		// REST snapshot loop runs as fast as the venue answers and spends
		// request weight shared by every process on the host IP.
		if wait := min(r.ttl/4, accountQuoteMinRefresh) - time.Since(lastRead); wait > 0 {
			select {
			case <-r.ctx.Done():
				return
			case <-time.After(wait):
			}
		}
		// the limit is per host IP: the other symbols wait it out too
		if wait := time.UnixMilli(r.pausedUntil.Load()).Sub(wallNow()); wait > 0 {
			select {
			case <-r.ctx.Done():
				return
			case <-time.After(wait):
			}
		}
		lastRead = wallNow()
		if !r.refreshQuote(symbol, unit) {
			return
		}
		// a venue rate limit: polling inside its Retry-After window can escalate into an IP ban
		r.mu.RLock()
		pause := accountpkg.RateLimitPause(r.sourceErrors[unit.ID])
		r.mu.RUnlock()
		if pause > 0 {
			select {
			case <-r.ctx.Done():
				return
			case <-time.After(pause):
			}
		}
	}
}

// fallbackQuote reads the venue ticker for an instrument whose depth snapshot fails and whose held quote expired,
// so that protections and exits still see a current price. The ticker must be at most one TTL old. Its bid and ask
// are used, or its last price when it carries none.
func (r *marketRun) fallbackQuote(symbol string) (ledger.VisibleQuote, bool) {
	readCtx, done := context.WithTimeout(r.ctx, min(r.ttl, 15*time.Second))
	defer done()
	ticker, err := exgvenue.FetchTicker(r.exchange, symbol, r.ttl, map[string]any{banexg.ParamContext: readCtx, banexg.ParamRetry: 0})
	if err != nil || ticker == nil || ticker.Symbol != symbol {
		return ledger.VisibleQuote{}, false
	}
	received := wallNow().UnixMilli()
	// A ticker says no more about who stamped it: a stamp that is not ahead after the venue offset is the venue's,
	// else the host's.
	stamp := ticker.TimeStamp
	if offset, ok := r.clock.offset(readCtx, r.exchange, false); ok && stamp-offset <= received+accountClockSkewMS {
		stamp -= offset
	}
	observed, fresh := observedBookMS(stamp, received, r.ttl)
	if !fresh {
		return ledger.VisibleQuote{}, false
	}
	bid, ask := ticker.Bid, ticker.Ask
	if bid <= 0 || ask <= 0 {
		bid, ask = ticker.Last, ticker.Last
	}
	b, bidErr := ledger.DecimalBoundary(bid)
	a, askErr := ledger.DecimalBoundary(ask)
	if bidErr != nil || askErr != nil || !b.IsPositive() || a.LessThan(b) {
		return ledger.VisibleQuote{}, false
	}
	return ledger.VisibleQuote{Bid: b, Ask: a, AtMS: observed, ReceivedMS: received, ValidUntilMS: observed + r.ttl.Milliseconds(), Fallback: true}, true
}

// refreshQuote reads one symbol's REST depth quote, publishes it when it is not older than the held one and
// advances paper quotes and pending executions of a reconciled account. It reports false when the stream
// ended during the read.
func (r *marketRun) refreshQuote(symbol string, unit ledger.Instrument) bool {
	q, err := r.readQuote(symbol)
	if err != nil {
		if r.ctx.Err() != nil {
			return false
		}
		if pause := accountpkg.RateLimitPause(err); pause > 0 {
			r.pausedUntil.Store(wallNow().Add(pause).UnixMilli())
		}
		r.setFailure(unit.ID, err)
		r.mu.RLock()
		held, ok := r.quotes[unit.ID]
		r.mu.RUnlock()
		if ok && !held.Fallback && held.ValidUntilMS > wallNow().UnixMilli() || accountpkg.RateLimitPause(err) > 0 {
			return true
		}
		if q, ok = r.fallbackQuote(symbol); ok {
			r.publishQuote(unit, q)
		}
		return true
	}
	r.mu.RLock()
	stale := q.AtMS < r.quotes[unit.ID].AtMS
	r.mu.RUnlock()
	if !stale {
		r.setFailure(unit.ID, nil)
		r.publishQuote(unit, q)
	}
	return true
}

// publishQuote publishes q when it is not older than the held one and advances paper quotes and pending executions
// of a reconciled account.
func (r *marketRun) publishQuote(unit ledger.Instrument, q ledger.VisibleQuote) {
	now := max(wallNow().UnixMilli(), q.ReceivedMS)
	r.mu.Lock()
	old := r.quotes[unit.ID]
	if q.AtMS < old.AtMS {
		r.mu.Unlock()
		return
	}
	r.quotes[unit.ID] = q
	r.mu.Unlock()
	err := r.borrow.WithState(func(service *accountpkg.SharedAccount) error {
		if !service.Reconciled() {
			return nil
		}
		if err := service.AdvancePaperQuote(r.ctx, unit.ID, q, now); err != nil {
			return err
		}
		return service.AdvancePendingExecution(r.ctx, now)
	})
	if err != nil && r.ctx.Err() == nil {
		// Missing account marks are a recoverable admission failure,
		// not evidence that the account ledger became uncertain.
		r.stream.mu.Lock()
		r.stream.err = err
		r.stream.mu.Unlock()
		return
	}
	r.account.NotifyCommitted()
}

// supervise turns depth-subscription updates into refresh wake-ups and re-subscribes after an outage, until
// the stream ends; it then waits for the workers and releases the borrow.
func (r *marketRun) supervise(updates <-chan *banexg.OrderBook) {
	defer close(r.stream.done)
	defer r.borrow.Release()
	defer r.workers.Wait()
	defer r.cancel()
	for {
		select {
		case <-r.ctx.Done():
			return
		case book, ok := <-updates:
			if !ok {
				// The venue closes the channel when ctx ends, and select may take it before ctx.Done: that is
				// Close, not an interrupted source.
				if r.ctx.Err() != nil {
					return
				}
				for _, unit := range r.units {
					r.setFailure(unit.Instrument.ID, errors.New("execution: account depth subscription interrupted"))
				}
				// A public source outage does not invalidate settled account
				// state. Withdraw its quotes, retry subscription, and resume.
				if updates = r.resubscribe(); updates == nil {
					return
				}
				continue
			}
			if book == nil || r.wake[book.Symbol] == nil {
				continue
			}
			select {
			case r.wake[book.Symbol] <- struct{}{}:
			default:
			}
		}
	}
}

// resubscribe retries the depth subscription and returns the new update channel, or nil when the stream ended
// first. The wait doubles from resubscribeMinWait to resubscribeMaxWait; a venue rate limit is waited out for its
// Retry-After, which also pauses the REST quote reads (the limit is per host IP).
func (r *marketRun) resubscribe() <-chan *banexg.OrderBook {
	wait := resubscribeMinWait
	for {
		select {
		case <-r.ctx.Done():
			return nil
		case <-time.After(wait):
		}
		updates, err := watchAccountDepth(r.exchange, r.symbols, r.ctx)
		if err == nil && updates != nil {
			return updates
		}
		wait = min(2*wait, resubscribeMaxWait)
		if pause := accountpkg.RateLimitPause(err); pause > 0 {
			r.pausedUntil.Store(wallNow().Add(pause).UnixMilli())
			wait = max(wait, pause)
			log.Warn("venue rate limit on the depth subscription; waiting before retrying", zap.Duration("wait", wait), zap.Error(err))
		}
	}
}

const (
	resubscribeMinWait = 250 * time.Millisecond
	resubscribeMaxWait = 30 * time.Second
)

// accountQuoteDepthLevels is the depth requested for account quotes, both for
// the REST snapshot and the websocket wake-up subscription. Only the best bid
// and ask are used. A full REST book costs several times the request weight
// (Binance: 500 levels weigh 10, 5 levels weigh 2), and an unlimited websocket
// subscription is an incremental book that banexg seeds and re-seeds with REST
// snapshots after every gap; a small limit subscribes to a self-contained
// partial-depth stream instead (no REST weight).
const accountQuoteDepthLevels = 5

// watchAccountDepth subscribes the wake-up depth stream with the small limit
// and falls back to the SDK default depth when the venue does not offer that
// limit (banexg reports CodeParamInvalid), so no venue-specific list is kept.
func watchAccountDepth(exchange banexg.Venue, symbols []string, ctx context.Context) (chan *banexg.OrderBook, *errs.Error) {
	watcher, err := exgvenue.Require[banexg.OrderBookWatcher](exchange)
	if err != nil {
		return nil, err
	}
	updates, err := watcher.WatchOrderBooks(symbols, accountQuoteDepthLevels, map[string]any{banexg.ParamContext: ctx})
	if err != nil && err.Code == errs.CodeParamInvalid {
		return watcher.WatchOrderBooks(symbols, 0, map[string]any{banexg.ParamContext: ctx})
	}
	return updates, err
}

// accountQuoteMinRefresh caps the minimum spacing of REST quote snapshots per
// instrument (websocket depth only wakes the refresh earlier, never faster).
// The spacing is min(TTL/4, accountQuoteMinRefresh): 1s for the Hub's 5s TTL.
const accountQuoteMinRefresh = time.Second

// accountClockSkewMS is how far an exchange book timestamp may lie ahead of
// the local receive time. NTP-synchronised hosts routinely run a few hundred
// milliseconds behind an exchange; without this tolerance account registration
// and every quote read failed on such hosts. A book within the tolerance is
// treated as observed at the receive time (it cannot be older than that); a
// book further in the future still indicates a broken clock and is refused.
const accountClockSkewMS = 1000

// observedBookMS applies accountClockSkewMS to a venue book timestamp. It
// returns the observation time (never later than the local receive time) and
// whether the book is fresh within ttl. Every account quote read uses it.
func observedBookMS(bookMS, received int64, ttl time.Duration) (int64, bool) {
	if bookMS <= 0 || bookMS > received+accountClockSkewMS {
		return 0, false
	}
	observed := min(bookMS, received)
	return observed, received-observed < ttl.Milliseconds()
}

func accountBookQuote(book *banexg.OrderBook, received int64, ttl time.Duration) (ledger.VisibleQuote, error) {
	if book == nil || book.Bids == nil || book.Asks == nil {
		return ledger.VisibleQuote{}, errors.New("execution: invalid or stale account depth timestamp")
	}
	if book.TimeStamp > received+accountClockSkewMS {
		return ledger.VisibleQuote{}, &ClockSkewError{BookMS: book.TimeStamp, ReceivedMS: received, ToleranceMS: accountClockSkewMS}
	}
	observed, fresh := observedBookMS(book.TimeStamp, received, ttl)
	if !fresh {
		return ledger.VisibleQuote{}, fmt.Errorf("%w: invalid or stale account depth timestamp", accountpkg.ErrAccountQuoteNotVisible)
	}
	bid, _ := book.Bids.Level(0)
	ask, _ := book.Asks.Level(0)
	b, err := ledger.DecimalBoundary(bid)
	if err != nil {
		return ledger.VisibleQuote{}, err
	}
	a, err := ledger.DecimalBoundary(ask)
	if err != nil || !b.IsPositive() || a.LessThan(b) {
		return ledger.VisibleQuote{}, errors.New("execution: invalid account depth spread")
	}
	return ledger.VisibleQuote{Bid: b, Ask: a, AtMS: observed, ReceivedMS: received, ValidUntilMS: observed + ttl.Milliseconds()}, nil
}
