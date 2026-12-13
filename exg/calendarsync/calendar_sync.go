package calendarsync

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

const (
	// calendarDatesLeadDays is how many days before the wanted range a provider is asked for when its answer
	// lists dates without sessions and the market has a night session: whether the first wanted day starts with
	// a night session depends on the trading day before it. Answers with sessions need no lead: the contract
	// lists every session under the day it settles in.
	calendarDatesLeadDays = 10
	// defaultMaxClosedDays is the longest run of dates without a trading day an answer of a provider that does
	// not declare its span (banexg.CalendarSpanProvider) may contain before that stretch is taken as "the
	// provider has no data here" instead of "the market was closed". Real closures are shorter (the longest
	// regular ones are about ten days).
	defaultMaxClosedDays = 16
)

// CalendarSyncer keeps stored calendars complete for the date ranges callers need. It has no state besides its
// configuration and may be shared.
type CalendarSyncer struct {
	Store CalendarStore
	// MaxClosedDays overrides defaultMaxClosedDays when positive.
	MaxClosedDays int
}

// Sync makes the calendars of markets on venue cover the dates from..to (YYYYMMDD, inclusive, in each
// calendar's own time zone) and returns them by calendar id (see CalendarRefOf). Markets that are always open
// map to calendar.FullDay and touch nothing.
//
// Only the dates the stored coverage lacks are obtained:
//
//   - from the venue's banexg.CalendarProvider when it has that capability. It is asked with the exchange
//     first and with the symbol when that fails or when the instrument has its own hours. An answer that
//     breaks the CalendarProvider contract (banexg.CheckCalendar) is discarded with the reason logged. An
//     answer that carries dates but no sessions is combined with the market's session templates, the unlisted
//     weekdays becoming holidays. A provider that declares what it knows (banexg.CalendarSpanProvider) is asked
//     for, and trusted on, exactly the wanted dates inside that span. For one that does not, stretches at
//     either end of the answer without any trading day for more than MaxClosedDays are not taken as covered,
//     and an answer with such a stretch in the middle is discarded.
//   - from the market's session templates for whatever the provider did not cover: weekends are skipped and
//     holidays are unknown, so the coverage is recorded with CalendarSourceTemplate.
//
// A calendar stored from templates is fetched again over its whole range when the venue has a provider, which
// upgrades it once the provider can answer. When neither source yields the wanted range the calendar is
// returned with the coverage it has; use Calendar.Covers, or CalendarLoader.Ensure which makes that an error.
func (s *CalendarSyncer) Sync(ctx context.Context, venue banexg.Venue, markets []*banexg.Market, from, to int32) (map[string]*calendar.Calendar, *errs.Error) {
	if s == nil || s.Store == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar store is required")
	}
	if venue == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar sync needs a venue")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if _, ok := dateEpochDay(from); !ok {
		return nil, errs.NewMsg(core.ErrBadConfig, "invalid calendar range %d-%d", from, to)
	}
	if _, ok := dateEpochDay(to); !ok || from > to {
		return nil, errs.NewMsg(core.ErrBadConfig, "invalid calendar range %d-%d", from, to)
	}
	refs, _, err := calendarRefs(venue.Info(), markets)
	if err != nil {
		return nil, err
	}
	var provider calendarSource
	provider.days, _ = venueCapability[banexg.CalendarProvider](venue)
	if provider.days != nil {
		provider.span, _ = venueCapability[banexg.CalendarSpanProvider](venue)
	}
	res := make(map[string]*calendar.Calendar, len(refs))
	for _, ref := range refs {
		if ref.ID == calendar.FullDayID {
			res[ref.ID] = calendar.FullDay
			continue
		}
		cal, err := s.syncOne(ctx, provider, ref, from, to)
		if err != nil {
			return nil, err
		}
		if cal != nil {
			res[ref.ID] = cal
		}
	}
	return res, nil
}

// calendarRefs derives the distinct calendars of markets, ascending by id, and the calendar id of each symbol.
// When markets of one calendar disagree on whether the session templates are known, the ref that knows them is
// kept.
func calendarRefs(info *banexg.ExgInfo, markets []*banexg.Market) ([]CalendarRef, map[string]string, *errs.Error) {
	sorted := slices.Clone(markets)
	slices.SortStableFunc(sorted, func(a, b *banexg.Market) int {
		switch {
		case a == nil || b == nil:
			return 0
		case a.Symbol < b.Symbol:
			return -1
		case a.Symbol > b.Symbol:
			return 1
		}
		return 0
	})
	byID := make(map[string]CalendarRef)
	bySymbol := make(map[string]string, len(markets))
	for _, market := range sorted {
		ref, err := CalendarRefOf(info, market)
		if err != nil {
			return nil, nil, errs.New(core.ErrBadConfig, err)
		}
		bySymbol[market.Symbol] = ref.ID
		if old, ok := byID[ref.ID]; !ok || (old.Template == "" && ref.Template != "") {
			byID[ref.ID] = ref
		}
	}
	refs := make([]CalendarRef, 0, len(byID))
	for _, ref := range byID {
		refs = append(refs, ref)
	}
	slices.SortFunc(refs, func(a, b CalendarRef) int {
		switch {
		case a.ID < b.ID:
			return -1
		case a.ID > b.ID:
			return 1
		}
		return 0
	})
	return refs, bySymbol, nil
}

// venueCapability resolves an optional capability of a venue through the local wrappers.
func venueCapability[T any](venue banexg.Venue) (T, bool) {
	var zero T
	for depth := 0; venue != nil && depth < 4; depth++ {
		if capability, ok := venue.(T); ok {
			return capability, true
		}
		switch wrapper := venue.(type) {
		case interface{ UnderlyingVenue() banexg.Venue }:
			venue = wrapper.UnderlyingVenue()
		case interface {
			UnderlyingExchange() banexg.BanExchange
		}:
			venue = wrapper.UnderlyingExchange()
		default:
			return zero, false
		}
	}
	return zero, false
}

type dateRange struct{ from, to int32 }

// calendarSource is the calendar capability of a venue: days is nil when it has none, span when it does not
// declare the range of dates it knows.
type calendarSource struct {
	days banexg.CalendarProvider
	span banexg.CalendarSpanProvider
}

func (s *CalendarSyncer) syncOne(ctx context.Context, provider calendarSource, ref CalendarRef, from, to int32) (*calendar.Calendar, *errs.Error) {
	cov, err := s.Store.GetCalendarCoverage(ctx, ref.ID)
	if err != nil {
		return nil, err
	}
	if cov != nil && ref.Template == "" && cov.Template != "" && cov.TZ == ref.TZ {
		// This venue does not tell the sessions; reuse the ones the calendar was stored with.
		if sessions, ok := parseCalendarTemplate(cov.Template); ok {
			ref.Sessions, ref.Template = sessions, cov.Template
		}
	}
	var missing []dateRange
	switch {
	case cov == nil:
		missing = []dateRange{{from, to}}
	case cov.TZ != ref.TZ || cov.Template != ref.Template || (cov.Source == CalendarSourceTemplate && provider.days != nil):
		// The stored days cannot simply be extended: replace them over the union of both ranges.
		missing = []dateRange{{min(from, cov.From), max(to, cov.To)}}
	default:
		if from < cov.From {
			missing = append(missing, dateRange{from, addDays(cov.From, -1)})
		}
		if to > cov.To {
			missing = append(missing, dateRange{addDays(cov.To, 1), to})
		}
	}
	for _, r := range missing {
		up := s.collect(ctx, provider, ref, r, cov)
		if up == nil {
			continue
		}
		saved, err := s.Store.SaveCalendar(ctx, up)
		if err != nil {
			return nil, err
		}
		cov = saved
	}
	cal, _, err := LoadCalendar(ctx, s.Store, ref.ID)
	return cal, err
}

// collect builds the update for one missing date range, nil when nothing usable can be obtained for it.
func (s *CalendarSyncer) collect(ctx context.Context, provider calendarSource, ref CalendarRef, r dateRange, cov *CalendarCoverage) *CalendarUpdate {
	up := &CalendarUpdate{ID: ref.ID, TZ: ref.TZ, Template: ref.Template, From: r.from, To: r.to}
	var got []calendar.Day
	have := dateRange{}
	if provider.days != nil {
		got, have = s.providerDays(ctx, provider, ref, r)
	}
	if len(got) > 0 && have == r {
		up.Source, up.Days = CalendarSourceProvider, got
		return up
	}
	if slices.ContainsFunc(ref.Sessions, func(t calendar.Template) bool { return t.Kind == calendar.KindRegular }) {
		// The templates were validated when the ref was derived, so the only failure left is a range without
		// any trading day (a weekend): that is an empty day list, not an error.
		all, _ := calendar.ExpandTemplates(CalendarTemplateSpec(ref, r.from, r.to))
		up.Source, up.Days = CalendarSourceTemplate, all
		if len(got) > 0 {
			mixed := make([]calendar.Day, 0, len(all)+len(got))
			for _, day := range all {
				if day.Date < have.from || day.Date > have.to {
					mixed = append(mixed, day)
				}
			}
			mixed = append(mixed, got...)
			slices.SortFunc(mixed, func(a, b calendar.Day) int { return int(a.Date) - int(b.Date) })
			// When provider days and template days do not fit together at their seam, one source is used.
			if _, err := calendar.New(mixed, ref.TZ, &calendar.Options{From: r.from, To: r.to}); err == nil {
				up.Days = mixed
			}
		}
		return up
	}
	if len(got) == 0 {
		log.Warn("calendar: no provider data and no session template", zap.String("calendar", ref.ID),
			zap.Int32("from", r.from), zap.Int32("to", r.to))
		return nil
	}
	// Provider data for a part of the range and nothing to fill the rest with: store the part when it keeps
	// the coverage contiguous.
	if cov != nil && !(have.from <= cov.From && have.to >= cov.To) &&
		have.to != addDays(cov.From, -1) && have.from != addDays(cov.To, 1) {
		log.Warn("calendar: provider data does not reach the stored coverage", zap.String("calendar", ref.ID),
			zap.Int32("from", have.from), zap.Int32("to", have.to))
		return nil
	}
	up.Source, up.Days, up.From, up.To = CalendarSourceProvider, got, have.from, have.to
	return up
}

// providerDays asks the provider for r and returns the days it can vouch for and the date range they are
// complete for (a sub-range of r); no days when the provider cannot serve the calendar.
func (s *CalendarSyncer) providerDays(ctx context.Context, provider calendarSource, ref CalendarRef, r dateRange) ([]calendar.Day, dateRange) {
	loc, err := time.LoadLocation(ref.TZ)
	if err != nil {
		return nil, dateRange{}
	}
	// The contract takes [date(startMS), date(endMS)] in the calendar's zone, both ends included.
	fetch := func(arg string, want dateRange) ([]calendar.Day, error) {
		raw, err := provider.days.FetchCalendar(arg, dateMidnightMS(want.from, loc), dateMidnightMS(addDays(want.to, 1), loc)-1, nil)
		if err != nil {
			return nil, fmt.Errorf("fetch failed: %s", err.Short())
		}
		return CalendarDays(raw, ref.TZ)
	}
	// withLead puts the trading dates just before a dates-only answer in front of it when the market has a
	// night session, and returns the first date the provider answered for: whether the first wanted day starts
	// with a night session depends on the trading date before it, and a lead without any trading date says the
	// market was closed. When the provider cannot tell, the templates assume the weekday before traded.
	hasNight := slices.ContainsFunc(ref.Sessions, func(t calendar.Template) bool { return t.Kind == calendar.KindNight })
	withLead := func(arg string, want dateRange, span *banexg.CalendarSpan, dates []calendar.Day) ([]calendar.Day, int32) {
		lead := dateRange{addDays(want.from, -calendarDatesLeadDays), addDays(want.from, -1)}
		if span != nil {
			lead, _ = clipDateRange(lead, *span)
		}
		if !hasNight || lead.from > lead.to {
			return dates, dates[0].Date
		}
		before, err := fetch(arg, lead)
		if err != nil || (len(before) > 0 && before[0].Sessions != nil) {
			return dates, dates[0].Date
		}
		return append(before, dates...), lead.from
	}
	var args []string
	if ref.Exchange != "" {
		args = append(args, ref.Exchange)
	}
	args = append(args, ref.Symbol)
	var days []calendar.Day
	have, bounded := r, false
	for _, arg := range args {
		if ctx.Err() != nil {
			return nil, dateRange{}
		}
		want := r
		var span *banexg.CalendarSpan // nil: the provider does not declare what it knows
		if provider.span != nil {
			declared, err := provider.span.FetchCalendarSpan(arg, nil)
			if err != nil {
				log.Warn("calendar: provider span is not available", zap.String("calendar", ref.ID), zap.String("market", arg), zap.String("err", err.Short()))
				continue
			}
			if span = declared; span != nil {
				var ok bool
				if want, ok = clipDateRange(r, *span); !ok {
					continue // the provider knows nothing about these dates
				}
			}
		}
		conv, err := fetch(arg, want)
		switch {
		case err != nil:
		case len(conv) == 0:
			continue
		case conv[0].Sessions == nil:
			dates, from := withLead(arg, want, span, conv)
			conv, err = calendarFromDates(ref, dates, from)
		case arg != ref.Symbol && !ref.ExchangeWide:
			continue // exchange-wide sessions are not the hours of this instrument
		}
		if err != nil {
			// Not repaired and not guessed: the next source (the symbol, then the session templates) is used.
			log.Warn("calendar: provider answer is unusable", zap.String("calendar", ref.ID), zap.String("market", arg), zap.Error(err))
			continue
		}
		lo, _ := slices.BinarySearchFunc(conv, want.from, func(d calendar.Day, date int32) int { return int(d.Date) - int(date) })
		hi, _ := slices.BinarySearchFunc(conv, want.to+1, func(d calendar.Day, date int32) int { return int(d.Date) - int(date) })
		if lo < hi {
			days, have, bounded = conv[lo:hi], want, span != nil
			break
		}
	}
	if len(days) == 0 {
		return nil, dateRange{}
	}
	if bounded {
		return days, have // every date of the declared span is known: a long closure inside it is real
	}
	// The provider does not say what it knows. Sources that answer from a rolling window or from recurring
	// rules return nothing, not an error, for dates they have no data for, so a long stretch without trading
	// days is read as missing data.
	limit := s.MaxClosedDays
	if limit <= 0 {
		limit = defaultMaxClosedDays
	}
	prev, _ := dateEpochDay(r.from)
	prev--
	for i, day := range days {
		z, _ := dateEpochDay(day.Date)
		if z-prev-1 > limit {
			if i > 0 {
				log.Warn("calendar: provider answer has a hole", zap.String("calendar", ref.ID),
					zap.Int32("after", days[i-1].Date), zap.Int32("before", day.Date))
				return nil, dateRange{}
			}
			have.from = day.Date
		}
		prev = z
	}
	if end, _ := dateEpochDay(r.to); end-prev > limit {
		have.to = days[len(days)-1].Date
	}
	return days, have
}

// clipDateRange intersects r with the dates a provider knows; ok is false when they do not meet.
func clipDateRange(r dateRange, span banexg.CalendarSpan) (dateRange, bool) {
	if from, ok := parseDashedDate(span.From); ok && from > r.from {
		r.from = from
	}
	if to, ok := parseDashedDate(span.To); ok && to < r.to {
		r.to = to
	}
	return r, r.from <= r.to
}

// calendarFromDates builds the days of a provider answer that lists trading dates without sessions: the
// market's session templates are expanded from the date the answer starts at (from, on or before the first
// listed date) to the last listed date, every weekday the templates trade on that the provider did not list
// being a holiday. The expansion must yield exactly the
// listed dates; a listed date the templates would not trade on (a weekend make-up day) is an error.
//
// calendar.ExpandTemplates is the one expansion of templates into days, shared with the template fallback.
// banexg.ExpandSessions is not equivalent and is not used: it lists a night session only under the trading date
// that follows the trading date it starts on, so a masked night session that starts on a closed day (a Sunday
// evening open) is lost, and it needs the caller to say whether the exchange opens a night session on the eve of
// a holiday, which is not a fact a market carries.
func calendarFromDates(ref CalendarRef, dates []calendar.Day, from int32) ([]calendar.Day, error) {
	if len(ref.Sessions) == 0 {
		return nil, fmt.Errorf("provider lists dates without sessions and the market has no session templates")
	}
	var mask uint8
	for _, t := range ref.Sessions {
		if t.Kind != calendar.KindNight {
			mask |= t.Days
		}
	}
	listed := make(map[int32]bool, len(dates))
	for _, day := range dates {
		listed[day.Date] = true
	}
	spec := CalendarTemplateSpec(ref, min(from, dates[0].Date), dates[len(dates)-1].Date)
	first, _ := dateEpochDay(spec.From)
	last, _ := dateEpochDay(spec.To)
	for z := first; z <= last; z++ {
		date := epochDayDate(z)
		weekday := (z%7 + 11) % 7 // 1970-01-01 was a Thursday
		if mask&(1<<weekday) != 0 && !listed[date] {
			spec.Holidays = append(spec.Holidays, date)
		}
	}
	days, err := calendar.ExpandTemplates(spec)
	if err != nil {
		return nil, err
	}
	if len(days) != len(dates) {
		return nil, fmt.Errorf("provider lists %d trading dates, the session templates trade on %d of them", len(dates), len(days))
	}
	for i := range days {
		days[i].HalfDay = dates[i].HalfDay
	}
	return days, nil
}

// parseCalendarTemplate reads CalendarTemplateJSON back into templates.
func parseCalendarTemplate(text string) ([]calendar.Template, bool) {
	var doc struct {
		Sessions []templateJSON `json:"sessions"`
	}
	if err := json.Unmarshal([]byte(text), &doc); err != nil || len(doc.Sessions) == 0 {
		return nil, false
	}
	res := make([]calendar.Template, len(doc.Sessions))
	for i, t := range doc.Sessions {
		res[i] = calendar.Template{Kind: t.Kind, Days: t.Days, Start: t.Start, End: t.End}
	}
	return res, true
}

// CalendarLoader fills the calendar registry of one runtime. It owns no global state: create one per runtime
// and pass it, or its Registry, to whoever needs calendars.
type CalendarLoader struct {
	registry *calendar.Registry
	syncer   *CalendarSyncer
	mu       sync.Mutex
}

// NewCalendarLoader returns a loader that reads and extends calendars through store and registers them in
// registry (a new registry when nil).
func NewCalendarLoader(store CalendarStore, registry *calendar.Registry) *CalendarLoader {
	if registry == nil {
		registry = calendar.NewRegistry()
	}
	return &CalendarLoader{registry: registry, syncer: &CalendarSyncer{Store: store}}
}

// Registry returns the registry the loader fills.
func (l *CalendarLoader) Registry() *calendar.Registry {
	return l.registry
}

// Ensure makes the registry hold the calendar of every market of venue with coverage of the time range
// [startMS, endMS) and returns the calendar id of each symbol. A calendar that is already registered and covers
// the range costs nothing; otherwise its stored coverage is extended (see CalendarSyncer.Sync) and the
// registered calendar is replaced by the extended one.
//
// Coverage is extended in whole calendar years, widened to full weeks (from the Monday on or before 1 January
// to the Sunday on or after 31 December), because week, month and multi-day buckets are only answerable when
// the periods they depend on are covered completely. It is an error when a calendar still does not cover
// startMS or endMS-1 afterwards, e.g. a range that reaches further into the future than its source knows.
func (l *CalendarLoader) Ensure(ctx context.Context, venue banexg.Venue, markets []*banexg.Market, startMS, endMS int64) (map[string]string, *errs.Error) {
	if venue == nil || endMS <= startMS {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar loader needs a venue and a time range")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	refs, bySymbol, err := calendarRefs(venue.Info(), markets)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	// Calendars are grouped by the date range they need, which depends on their time zone.
	pending := make(map[dateRange][]*banexg.Market)
	wanted := make(map[string]bool)
	for _, ref := range refs {
		if cal, ok := l.registry.Get(ref.ID); ok && cal.Covers(startMS) && cal.Covers(endMS-1) {
			continue
		}
		loc, err := time.LoadLocation(ref.TZ)
		if err != nil {
			return nil, errs.New(core.ErrBadConfig, err)
		}
		wanted[ref.ID] = true
		r := wholeYears(dateOfMS(startMS, loc), dateOfMS(endMS-1, loc))
		for _, market := range markets {
			if bySymbol[market.Symbol] == ref.ID {
				pending[r] = append(pending[r], market)
			}
		}
	}
	for r, group := range pending {
		cals, err := l.syncer.Sync(ctx, venue, group, r.from, r.to)
		if err != nil {
			return nil, err
		}
		for id, cal := range cals {
			if id != calendar.FullDayID {
				l.registry.Set(id, cal)
			}
		}
	}
	for id := range wanted {
		cal, ok := l.registry.Get(id)
		if !ok || !cal.Covers(startMS) || !cal.Covers(endMS-1) {
			return nil, errs.NewMsg(core.ErrBadConfig, "calendar %s does not cover the requested time range %d-%d", id, startMS, endMS)
		}
	}
	return bySymbol, nil
}

// wholeYears widens a date range to whole calendar years and then to whole Monday-based weeks.
func wholeYears(from, to int32) dateRange {
	first, _ := dateEpochDay(from/10000*10000 + 101)
	last, _ := dateEpochDay(to/10000*10000 + 1231)
	first -= ((first%7+11)%7 + 6) % 7 // back to Monday
	last += (7 - (last%7+11)%7) % 7   // forward to Sunday
	return dateRange{epochDayDate(first), epochDayDate(last)}
}
