package orm

import (
	"context"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// CalRef is the stable handle of one calendar of a runtime. Extending a calendar replaces the *calendar.Calendar
// behind the handle, so code that keeps a CalRef (a feeder, a cache entry) always reads the widest coverage
// without looking anything up again. A nil CalRef is the always-open calendar.
type CalRef struct {
	id    string
	owner *Calendars
	cal   atomic.Pointer[calendar.Calendar]
}

// Cal returns the current calendar: calendar.FullDay for a nil handle. A calendar that is not loaded yet is
// read from storage on the first call; while that fails the result is calendar.FullDay.
func (r *CalRef) Cal() *calendar.Calendar {
	if r == nil {
		return calendar.FullDay
	}
	if cal := r.cal.Load(); cal != nil {
		return cal
	}
	if r.owner != nil {
		r.owner.lazyLoad(r)
		if cal := r.cal.Load(); cal != nil {
			return cal
		}
	}
	return calendar.FullDay
}

// ID returns the calendar id, calendar.FullDayID for a nil handle.
func (r *CalRef) ID() string {
	if r == nil {
		return calendar.FullDayID
	}
	return r.id
}

// Loaded reports whether the handle holds a calendar (always true for the always-open one).
func (r *CalRef) Loaded() bool {
	return r == nil || r.cal.Load() != nil
}

// Calendars is the calendar service of one runtime: a thin layer over calendar.Registry (the id -> calendar
// table), calendarsync.CalendarLoader (sync and extension through a venue) and the stored calendars. Every Catalog owns
// one (Catalog.Calendars), so whoever has an instrument or a sid gets its *calendar.Calendar without touching
// storage:
//
//   - Of(ins), Instrument.Calendar(), Catalog.CalendarBySID(sid): the calendar, calendar.FullDay for instruments
//     that trade around the clock or name no calendar. The catalog attaches the handle to every instrument it
//     publishes, so a lookup is a pointer load (plus the sid slice index for CalendarBySID).
//   - Ref(ins): the stable handle, for code that outlives a calendar extension.
//   - Ensure: load or extend the calendars of a set of instruments for the time range a run needs.
//   - EnsureLive: the rolling horizon of a live process; call it at start-up and periodically.
//
// A calendar that is named by an instrument but neither registered nor stored is read from the database on its
// first lookup; when that fails too the instrument falls back to calendar.FullDay with one warning, and Ensure
// reports the error to callers that must not run on a guess.
type Calendars struct {
	mu       sync.Mutex
	registry *calendar.Registry
	store    calendarsync.CalendarStore
	storeFn  func() calendarsync.CalendarStore // late binding: the catalog's storage may be bound after the service exists
	loader   *calendarsync.CalendarLoader
	refs     map[string]*CalRef
	missing  map[string]bool // ids whose lazy load failed: do not hit storage again
	live     calendarHorizon
}

// calendarHorizon remembers the last EnsureLive request so that it can be repeated with a later clock.
type calendarHorizon struct {
	untilMS int64
}

const (
	// CalendarLiveLookback is how far before "now" a live process needs calendars: enough for warm-up back
	// calculation of daily strategies; Ensure widens it to whole years anyway.
	CalendarLiveLookback = int64(400) * 86_400_000
	// CalendarLiveHorizon is how far past "now" a live process keeps calendars loaded.
	CalendarLiveHorizon = int64(30) * 86_400_000
)

// NewCalendars returns a calendar service that reads stored calendars through store (nil: only calendars that
// are registered with Set or loaded by Ensure with a venue are known).
func NewCalendars(store calendarsync.CalendarStore) *Calendars {
	c := &Calendars{registry: calendar.NewRegistry(), refs: make(map[string]*CalRef), missing: make(map[string]bool)}
	c.bindStore(store)
	return c
}

func (c *Calendars) bindStore(store calendarsync.CalendarStore) {
	c.store = store
	if store != nil {
		c.loader = calendarsync.NewCalendarLoader(store, c.registry)
	}
}

// BindStore sets the store calendars are read from and synced into. Lookups that failed before are retried.
func (c *Calendars) BindStore(store calendarsync.CalendarStore) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.bindStore(store)
	c.missing = make(map[string]bool)
}

// Registry returns the id -> calendar table the service fills.
func (c *Calendars) Registry() *calendar.Registry {
	if c == nil {
		return nil
	}
	return c.registry
}

func is24x7ID(id string) bool {
	return id == "" || id == calendar.FullDayID
}

// Of returns the calendar of an instrument. Instruments without a calendar id, and the 24x7 id, give
// calendar.FullDay, so crypto pays one string comparison; an instrument published by the owning catalog carries
// its handle, so the lookup is a pointer load.
func (c *Calendars) Of(ins *Instrument) *calendar.Calendar {
	if ins == nil || is24x7ID(ins.CalendarID) || c == nil {
		return calendar.FullDay
	}
	return c.Ref(ins).Cal()
}

// Ref returns the stable handle of an instrument's calendar, nil (always open) for 24x7 instruments.
func (c *Calendars) Ref(ins *Instrument) *CalRef {
	if ins == nil || is24x7ID(ins.CalendarID) || c == nil {
		return nil
	}
	if ref := ins.cal; ref != nil && ref.owner == c && ref.id == ins.CalendarID {
		return ref
	}
	return c.refOf(ins.CalendarID)
}

// ByID returns the calendar registered under id. ok is false when it is neither loaded nor stored.
func (c *Calendars) ByID(id string) (*calendar.Calendar, bool) {
	if is24x7ID(id) {
		return calendar.FullDay, true
	}
	if c == nil {
		return nil, false
	}
	ref := c.refOf(id)
	c.lazyLoad(ref)
	if cal := ref.cal.Load(); cal != nil {
		return cal, true
	}
	return nil, false
}

// refOf returns the handle of id, creating it. It touches no storage and may be called under catalog locks.
func (c *Calendars) refOf(id string) *CalRef {
	c.mu.Lock()
	ref := c.refs[id]
	if ref == nil {
		ref = &CalRef{id: id, owner: c}
		if cal, ok := c.registry.Get(id); ok {
			ref.cal.Store(cal)
		}
		c.refs[id] = ref
	}
	c.mu.Unlock()
	return ref
}

// calendarStore returns the bound store, binding the catalog's storage on first use.
func (c *Calendars) calendarStore() calendarsync.CalendarStore {
	c.mu.Lock()
	store, fn := c.store, c.storeFn
	c.mu.Unlock()
	if store != nil || fn == nil {
		return store
	}
	if store = fn(); store != nil {
		c.BindStore(store)
	}
	return store
}

// lazyLoad reads the stored calendar of an unloaded handle, once per id until BindStore, Set or Ensure.
func (c *Calendars) lazyLoad(ref *CalRef) {
	if ref.cal.Load() != nil {
		return
	}
	store := c.calendarStore()
	c.mu.Lock()
	if c.missing[ref.id] {
		c.mu.Unlock()
		return
	}
	c.missing[ref.id] = true
	c.mu.Unlock()
	if store == nil {
		log.Warn("calendar is not loaded and no calendar store is bound, treating the instrument as always open",
			zap.String("calendar", ref.id))
		return
	}
	cal, _, err := calendarsync.LoadCalendar(context.Background(), store, ref.id)
	if err != nil || cal == nil {
		log.Warn("calendar is not stored, treating the instrument as always open until it is synced",
			zap.String("calendar", ref.id), zap.Error(err))
		return
	}
	c.publish(ref.id, cal)
}

// publish registers cal under id and swaps it into the handle.
func (c *Calendars) publish(id string, cal *calendar.Calendar) {
	if is24x7ID(id) || cal == nil {
		return
	}
	c.registry.Set(id, cal)
	c.mu.Lock()
	ref := c.refs[id]
	if ref == nil {
		ref = &CalRef{id: id, owner: c}
		c.refs[id] = ref
	}
	ref.cal.Store(cal)
	delete(c.missing, id)
	c.mu.Unlock()
}

// Set registers a calendar under id: for tests, custom data and callers that build calendars themselves.
func (c *Calendars) Set(id string, cal *calendar.Calendar) {
	if c != nil {
		c.publish(id, cal)
	}
}

// CalendarNeed is one Ensure request.
type CalendarNeed struct {
	// Instruments whose calendars are needed. 24x7 instruments cost nothing.
	Instruments []*Instrument
	// StartMS and EndMS are the time range [StartMS, EndMS) the run reads, warm-up included.
	StartMS, EndMS int64
	// Venue, when set, may extend the stored calendars (its banexg.CalendarProvider, else the session templates
	// of its markets). Without a venue only stored calendars are used, widened in memory from their stored
	// session template when they end early.
	Venue banexg.Venue
	// MarketOf returns the venue's market of an instrument, nil when the venue does not list it. Required with
	// Venue.
	MarketOf func(*Instrument) *banexg.Market
}

// Ensure makes the calendars of need.Instruments cover [StartMS, EndMS) and publishes them to every handle.
// It returns an error naming the calendars that still do not cover the range: a run must not silently fall
// back to round-the-clock buckets for a session market.
func (c *Calendars) Ensure(ctx context.Context, need CalendarNeed) *errs.Error {
	if c == nil || need.EndMS <= need.StartMS {
		return nil
	}
	byID := make(map[string][]*Instrument)
	for _, ins := range need.Instruments {
		if ins == nil || is24x7ID(ins.CalendarID) {
			continue
		}
		byID[ins.CalendarID] = append(byID[ins.CalendarID], ins)
	}
	if len(byID) == 0 {
		return nil
	}
	covers := func(id string) bool {
		cal, ok := c.registry.Get(id)
		return ok && cal.Covers(need.StartMS) && cal.Covers(need.EndMS-1)
	}
	ids := make([]string, 0, len(byID))
	for id := range byID {
		if covers(id) {
			c.publish(id, mustCalendar(c.registry, id))
			continue
		}
		ids = append(ids, id)
	}
	sort.Strings(ids)
	store := c.calendarStore()
	c.mu.Lock()
	loader := c.loader
	c.mu.Unlock()
	// 1. Through the venue: sync storage and load.
	if need.Venue != nil && need.MarketOf != nil && loader != nil {
		var markets []*banexg.Market
		for _, id := range ids {
			for _, ins := range byID[id] {
				if market := need.MarketOf(ins); market != nil {
					markets = append(markets, market)
				}
			}
		}
		if len(markets) > 0 {
			if _, err := loader.Ensure(ctx, need.Venue, markets, need.StartMS, need.EndMS); err != nil {
				log.Warn("calendar sync through the venue failed, using stored calendars", zap.Error(err))
			}
		}
	}
	// 2. From storage by the id the instruments carry (a venue may derive another id for the same market).
	var lacking []string
	for _, id := range ids {
		if covers(id) {
			c.publish(id, mustCalendar(c.registry, id))
			continue
		}
		if store != nil {
			if cal := c.loadStored(ctx, store, id, need.StartMS, need.EndMS); cal != nil {
				c.publish(id, cal)
				if cal.Covers(need.StartMS) && cal.Covers(need.EndMS-1) {
					continue
				}
			}
		}
		lacking = append(lacking, id)
	}
	if len(lacking) > 0 {
		return errs.NewMsg(core.ErrBadConfig, "calendars %v do not cover %d-%d: sync them with a venue that provides them",
			lacking, need.StartMS, need.EndMS)
	}
	return nil
}

func mustCalendar(registry *calendar.Registry, id string) *calendar.Calendar {
	cal, _ := registry.Get(id)
	return cal
}

// loadStored reads calendar id and, when it ends early, widens it in memory with its stored session template.
func (c *Calendars) loadStored(ctx context.Context, store calendarsync.CalendarStore, id string, startMS, endMS int64) *calendar.Calendar {
	cov, err := store.GetCalendarCoverage(ctx, id)
	if err != nil || cov == nil {
		return nil
	}
	days, err := store.GetCalendarDays(ctx, id, cov.From, cov.To)
	if err != nil {
		return nil
	}
	cal, err := calendarsync.BuildCalendar(cov, days)
	if err != nil {
		log.Warn("stored calendar is invalid", zap.String("calendar", id), zap.Error(err))
		return nil
	}
	if cal.Covers(startMS) && cal.Covers(endMS-1) {
		return cal
	}
	from, to, zoneErr := calendarsync.CalendarYears(cov.TZ, startMS, endMS)
	if zoneErr != nil {
		return cal
	}
	if wide, ok := calendarsync.WidenCalendar(cov, days, from, to); ok {
		log.Warn("calendar widened from its session template: holidays in the added range are unknown",
			zap.String("calendar", id), zap.Int32("from", from), zap.Int32("to", to))
		return wide
	}
	return cal
}

// EnsureLive loads the calendars of a live process around nowMS: CalendarLiveLookback behind and
// CalendarLiveHorizon ahead. Calling it again later extends the horizon; it does nothing while the loaded
// horizon still reaches half of CalendarLiveHorizon past nowMS, so it is cheap to call on a timer.
func (c *Calendars) EnsureLive(ctx context.Context, need CalendarNeed, nowMS int64) *errs.Error {
	if c == nil {
		return nil
	}
	need.StartMS, need.EndMS = nowMS-CalendarLiveLookback, nowMS+CalendarLiveHorizon
	c.mu.Lock()
	fresh := c.live.untilMS-nowMS > CalendarLiveHorizon/2
	c.mu.Unlock()
	if fresh {
		// The horizon is fine; still resolve instruments that were added since.
		all := true
		for _, ins := range need.Instruments {
			if ins != nil && !is24x7ID(ins.CalendarID) {
				if cal, ok := c.registry.Get(ins.CalendarID); !ok || !cal.Covers(need.EndMS-CalendarLiveHorizon/2) {
					all = false
					break
				}
			}
		}
		if all {
			return nil
		}
	}
	if err := c.Ensure(ctx, need); err != nil {
		return err
	}
	c.mu.Lock()
	c.live.untilMS = need.EndMS
	c.mu.Unlock()
	return nil
}

// Calendars returns the calendar service of the catalog's runtime. It reads stored calendars through the
// catalog's storage once that is bound. It takes no catalog lock.
func (s *Catalog) Calendars() *Calendars {
	if s == nil {
		return nil
	}
	if c := s.calendars.Load(); c != nil {
		return c
	}
	c := NewCalendars(nil)
	c.storeFn = func() calendarsync.CalendarStore {
		if storage := s.Storage(); storage != nil {
			return NewCalendarStore(storage)
		}
		return nil
	}
	s.calendars.CompareAndSwap(nil, c)
	return s.calendars.Load()
}

// Calendar returns the calendar of an instrument, calendar.FullDay for a nil catalog, a nil instrument and
// instruments that trade around the clock. It works for instruments that were not published by this catalog.
func (s *Catalog) Calendar(ins *Instrument) *calendar.Calendar {
	if ins == nil || is24x7ID(ins.CalendarID) {
		return calendar.FullDay
	}
	if s == nil {
		return ins.Calendar()
	}
	return s.Calendars().Of(ins)
}

// CalendarBySID returns the calendar of the instrument with this sid: a slice index and a pointer load.
func (s *Catalog) CalendarBySID(sid int32) *calendar.Calendar {
	return s.BySID(sid).Calendar()
}

// CalendarRef returns the stable calendar handle of an instrument (nil = always open).
func (s *Catalog) CalendarRef(ins *Instrument) *CalRef {
	if s == nil || ins == nil || is24x7ID(ins.CalendarID) {
		return nil
	}
	return s.Calendars().Ref(ins)
}

// Calendar returns the trading calendar of the instrument: calendar.FullDay for a nil instrument, for one that
// trades around the clock, and for one that no catalog has published (a literal built by a test or a tool;
// bind those with Catalog.Calendars().Bind). Catalogs attach the handle when they publish an instrument, so
// this is a pointer load.
func (s *Instrument) Calendar() *calendar.Calendar {
	if s == nil || s.cal == nil {
		return calendar.FullDay
	}
	return s.cal.Cal()
}

// CalendarRef returns the handle Calendar reads through (nil = always open).
func (s *Instrument) CalendarRef() *CalRef {
	if s == nil {
		return nil
	}
	return s.cal
}

// Bind attaches the calendar handle of this service to an instrument that no catalog published.
func (c *Calendars) Bind(ins *Instrument) *Instrument {
	if c != nil && ins != nil {
		if is24x7ID(ins.CalendarID) {
			ins.cal = nil
		} else {
			ins.cal = c.refOf(ins.CalendarID)
		}
	}
	return ins
}

// calendarOf is the calendar of an instrument for a query owner: the instrument's own handle, else the
// catalog the query is bound to.
func (q *Queries) calendarOf(ins *Instrument) *calendar.Calendar {
	if ins == nil || is24x7ID(ins.CalendarID) {
		return calendar.FullDay
	}
	if ins.cal != nil || q == nil || q.symbols == nil {
		return ins.Calendar()
	}
	return q.symbols.Calendar(ins)
}
