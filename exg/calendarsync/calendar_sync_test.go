package calendarsync

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// memCalendarStore is an in-memory CalendarStore with the semantics of the database store.
type memCalendarStore struct {
	covs  map[string]*CalendarCoverage
	days  map[string]map[int32]calendar.Day
	saves []CalendarUpdate
	reads int
}

func newMemCalendarStore() *memCalendarStore {
	return &memCalendarStore{covs: map[string]*CalendarCoverage{}, days: map[string]map[int32]calendar.Day{}}
}

func (s *memCalendarStore) GetCalendarCoverage(_ context.Context, id string) (*CalendarCoverage, *errs.Error) {
	s.reads++
	if cov := s.covs[id]; cov != nil {
		copied := *cov
		return &copied, nil
	}
	return nil, nil
}

func (s *memCalendarStore) ListCalendarCoverage(context.Context) ([]*CalendarCoverage, *errs.Error) {
	var res []*CalendarCoverage
	for _, cov := range s.covs {
		res = append(res, cov)
	}
	slices.SortFunc(res, func(a, b *CalendarCoverage) int { return strings.Compare(a.ID, b.ID) })
	return res, nil
}

func (s *memCalendarStore) GetCalendarDays(_ context.Context, id string, from, to int32) ([]calendar.Day, *errs.Error) {
	s.reads++
	var res []calendar.Day
	for date, day := range s.days[id] {
		if date >= from && date <= to {
			res = append(res, day)
		}
	}
	slices.SortFunc(res, func(a, b calendar.Day) int { return int(a.Date) - int(b.Date) })
	return res, nil
}

func (s *memCalendarStore) SaveCalendar(ctx context.Context, up *CalendarUpdate) (*CalendarCoverage, *errs.Error) {
	cov, err := MergeCalendarCoverage(s.covs[up.ID], up)
	if err != nil {
		return nil, err
	}
	next := make(map[int32]calendar.Day)
	for date, day := range s.days[up.ID] {
		if date < up.From || date > up.To {
			next[date] = day
		}
	}
	for _, day := range up.Days {
		next[day.Date] = day
	}
	merged := make([]calendar.Day, 0, len(next))
	for _, day := range next {
		merged = append(merged, day)
	}
	slices.SortFunc(merged, func(a, b calendar.Day) int { return int(a.Date) - int(b.Date) })
	if _, err := BuildCalendar(cov, merged); err != nil {
		return nil, err
	}
	s.saves = append(s.saves, *up)
	s.covs[up.ID], s.days[up.ID] = cov, next
	return cov, nil
}

type calendarFetch struct {
	market     string
	start, end int64
}

// calendarVenueStub is a venue with an optional calendar provider. answer builds the provider reply.
type calendarVenueStub struct {
	banexg.Venue
	info    *banexg.ExgInfo
	answer  func(market string, startMS, endMS int64) ([]*banexg.TradingDay, *errs.Error)
	fetches []calendarFetch
}

func (v *calendarVenueStub) Info() *banexg.ExgInfo { return v.info }

type calendarProviderStub struct{ *calendarVenueStub }

func (p calendarProviderStub) FetchCalendar(market string, startMS, endMS int64, _ map[string]interface{}) ([]*banexg.TradingDay, *errs.Error) {
	p.fetches = append(p.fetches, calendarFetch{market, startMS, endMS})
	return p.answer(market, startMS, endMS)
}

// weekdayAnswer lists every Monday..Friday in the asked range except holidays, with the given sessions per day
// (clock minutes in tz, nil for a dates-only answer), limited to the dates known..knownTo when those are set.
func weekdayAnswer(tz string, holidays []string, sessions [][2]int, known, knownTo string) func(string, int64, int64) ([]*banexg.TradingDay, *errs.Error) {
	loc, _ := time.LoadLocation(tz)
	return func(_ string, startMS, endMS int64) ([]*banexg.TradingDay, *errs.Error) {
		var res []*banexg.TradingDay
		for t := time.UnixMilli(startMS).In(loc); t.UnixMilli() < endMS; t = t.AddDate(0, 0, 1) {
			date := t.Format(time.DateOnly)
			if t.Weekday() == time.Saturday || t.Weekday() == time.Sunday || slices.Contains(holidays, date) ||
				(known != "" && date < known) || (knownTo != "" && date > knownTo) {
				continue
			}
			day := &banexg.TradingDay{Date: date}
			for _, s := range sessions {
				day.Sessions = append(day.Sessions, &banexg.TradingSession{Kind: banexg.SessionRegular,
					Start: banexg.ClockMS(date, loc, s[0]), End: banexg.ClockMS(date, loc, s[1])})
			}
			res = append(res, day)
		}
		return res, nil
	}
}

func shanghaiStock(symbol string) *banexg.Market {
	m := &banexg.Market{Symbol: symbol}
	banexg.SetMic(m, "XSHG")
	return m
}

var shanghaiHours = [][2]int{{hm(9, 30), hm(11, 30)}, {hm(13, 0), hm(15, 0)}}

func TestCalendarSyncFetchesOnlyMissingCoverageFromProvider(t *testing.T) {
	store := newMemCalendarStore()
	stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "datavendor"},
		answer: weekdayAnswer("Asia/Shanghai", []string{"2024-01-01", "2024-02-12", "2024-02-13"}, shanghaiHours, "", "")}
	venue := calendarProviderStub{stub}
	syncer := &CalendarSyncer{Store: store}
	ctx := context.Background()
	markets := []*banexg.Market{shanghaiStock("600519.SH"), shanghaiStock("600000.SH")}

	cals, err := syncer.Sync(ctx, venue, markets, 20240101, 20240131)
	if err != nil {
		t.Fatal(err)
	}
	cal := cals["XSHG"]
	if len(cals) != 1 || cal == nil {
		t.Fatalf("calendars = %v", cals)
	}
	cov := store.covs["XSHG"]
	if cov.Source != CalendarSourceProvider || cov.From != 20240101 || cov.To != 20240131 || cov.TZ != "Asia/Shanghai" || cov.Template == "" {
		t.Fatalf("coverage = %+v", cov)
	}
	// One fetch, by exchange code, of exactly the wanted local dates: the first and the last millisecond.
	loc, _ := time.LoadLocation("Asia/Shanghai")
	wantStart := time.Date(2024, 1, 1, 0, 0, 0, 0, loc).UnixMilli()
	wantEnd := time.Date(2024, 2, 1, 0, 0, 0, 0, loc).UnixMilli() - 1
	if len(stub.fetches) != 1 || stub.fetches[0] != (calendarFetch{"XSHG", wantStart, wantEnd}) {
		t.Fatalf("fetches = %+v", stub.fetches)
	}
	if _, ok := cal.Day(20240101); ok {
		t.Fatal("the provider's holiday is stored as a trading day")
	}
	if _, ok := cal.Day(20231229); ok {
		t.Fatal("days outside the wanted range were stored")
	}
	newYear := time.Date(2024, 1, 1, 10, 0, 0, 0, loc).UnixMilli()
	if !cal.Covers(newYear) || cal.IsOpen(newYear) || !cal.IsOpen(newYear+86400000) {
		t.Fatal("holiday and first trading day are not answered from the provider data")
	}

	// The same range again: nothing is fetched or written.
	stub.fetches, store.saves = nil, nil
	if _, err := syncer.Sync(ctx, venue, markets, 20240102, 20240131); err != nil {
		t.Fatal(err)
	}
	if len(stub.fetches) != 0 || len(store.saves) != 0 {
		t.Fatalf("covered range was fetched again: fetches=%+v saves=%d", stub.fetches, len(store.saves))
	}
	// A wider range: only the two missing ends are fetched.
	cals, err = syncer.Sync(ctx, venue, markets, 20231201, 20240229)
	if err != nil {
		t.Fatal(err)
	}
	if len(stub.fetches) != 2 || len(store.saves) != 2 ||
		store.saves[0].From != 20231201 || store.saves[0].To != 20231231 || store.saves[1].From != 20240201 || store.saves[1].To != 20240229 {
		t.Fatalf("incremental fetch: fetches=%+v saves=%+v", stub.fetches, store.saves)
	}
	cov = store.covs["XSHG"]
	if cov.From != 20231201 || cov.To != 20240229 || cov.Source != CalendarSourceProvider {
		t.Fatalf("extended coverage = %+v", cov)
	}
	if _, ok := cals["XSHG"].Day(20240212); ok {
		t.Fatal("holiday inside the extension is a trading day")
	}
	if day, ok := cals["XSHG"].Day(20231229); !ok || len(day.Sessions) != 2 {
		t.Fatalf("extension days missing: %+v", day)
	}
}

func TestCalendarSyncExpandsTemplatesWithoutProviderAndUpgradesLater(t *testing.T) {
	store := newMemCalendarStore()
	ctx := context.Background()
	syncer := &CalendarSyncer{Store: store}
	markets := []*banexg.Market{shanghaiStock("600519.SH")}
	plain := &calendarVenueStub{info: &banexg.ExgInfo{ID: "broker"}}

	cals, err := syncer.Sync(ctx, plain, markets, 20240101, 20240131)
	if err != nil {
		t.Fatal(err)
	}
	if cov := store.covs["XSHG"]; cov.Source != CalendarSourceTemplate {
		t.Fatalf("template coverage = %+v", cov)
	}
	// Weekends are skipped; the holiday is unknown and therefore listed.
	if _, ok := cals["XSHG"].Day(20240101); !ok {
		t.Fatal("template calendar must list every weekday")
	}
	if _, ok := cals["XSHG"].Day(20240106); ok {
		t.Fatal("template calendar lists a Saturday")
	}
	saves := len(store.saves)
	if _, err := syncer.Sync(ctx, plain, markets, 20240101, 20240131); err != nil || len(store.saves) != saves {
		t.Fatalf("template calendar was rewritten without a provider: err=%v", err)
	}

	// A venue with a provider replaces the template days over the whole stored range plus the new one.
	stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "datavendor"},
		answer: weekdayAnswer("Asia/Shanghai", []string{"2024-01-01"}, shanghaiHours, "", "")}
	cals, err = syncer.Sync(ctx, calendarProviderStub{stub}, markets, 20240115, 20240209)
	if err != nil {
		t.Fatal(err)
	}
	cov := store.covs["XSHG"]
	if cov.Source != CalendarSourceProvider || cov.From != 20240101 || cov.To != 20240209 {
		t.Fatalf("upgraded coverage = %+v", cov)
	}
	if _, ok := cals["XSHG"].Day(20240101); ok {
		t.Fatal("holiday survived the upgrade to provider data")
	}
	// A venue without provider must not downgrade or refetch what is stored.
	saves = len(store.saves)
	if _, err := syncer.Sync(ctx, plain, markets, 20240101, 20240209); err != nil || len(store.saves) != saves {
		t.Fatalf("provider calendar was rewritten by a venue without provider: err=%v", err)
	}
}

func TestCalendarSyncCombinesProviderDatesWithNightTemplates(t *testing.T) {
	store := newMemCalendarStore()
	// The exchange-wide answer lists dates only; a symbol answer must not be needed.
	dates := weekdayAnswer("Asia/Shanghai", []string{"2024-02-09", "2024-02-12", "2024-02-13", "2024-02-14", "2024-02-15", "2024-02-16"}, nil, "", "")
	stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "futures"}}
	stub.answer = func(market string, startMS, endMS int64) ([]*banexg.TradingDay, *errs.Error) {
		if market != "XSGE" {
			return nil, errs.NewMsg(errs.CodeRunTime, "symbol calendars are not expected here")
		}
		return dates(market, startMS, endMS)
	}
	rb := &banexg.Market{Symbol: "rb2405", ExgReal: "XSGE", TimeZone: "Asia/Shanghai", Sessions: rbSessions}
	cals, err := (&CalendarSyncer{Store: store}).Sync(context.Background(), calendarProviderStub{stub}, []*banexg.Market{rb}, 20240201, 20240229)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := CalendarID(stub.info, rb)
	cal := cals[id]
	// Two fetches: the wanted dates, then, because the answer has no sessions and the product trades at night,
	// the dates just before them.
	if cal == nil || store.covs[id].Source != CalendarSourceProvider || len(stub.fetches) != 2 ||
		stub.fetches[1].end != stub.fetches[0].start-1 || stub.fetches[1].start != localMS(t, "Asia/Shanghai", 2024, time.January, 22, 0, 0) {
		t.Fatalf("calendars=%v cov=%+v fetches=%+v", cals, store.covs[id], stub.fetches)
	}
	ms := func(d, h, m int) int64 { return localMS(t, "Asia/Shanghai", 2024, time.February, d, h, m) }
	// Wednesday 02-07 evening belongs to Thursday 02-08, the last day before the holiday.
	if date, ok := cal.TradingDay(ms(7, 21, 30)); !ok || date != 20240208 {
		t.Fatalf("night before the last pre-holiday day: %d %v", date, ok)
	}
	// Thursday 02-08 evening leads into the holiday: no night session, and Monday 02-19 starts with its day session.
	if cal.IsOpen(ms(8, 21, 30)) {
		t.Fatal("a night session trades into the holiday")
	}
	first, ok := cal.Day(20240219)
	if !ok || first.Sessions[0].Kind != calendar.KindRegular || first.Sessions[0].Start != ms(19, 9, 0) {
		t.Fatalf("first day after the holiday = %+v", first)
	}
	if _, ok := cal.Day(20240212); ok {
		t.Fatal("holiday listed as trading day")
	}
	// A normal Monday gets Friday's night session.
	if date, ok := cal.TradingDay(ms(23, 22, 0)); !ok || date != 20240226 {
		t.Fatalf("Friday night trading day = %d %v", date, ok)
	}
	// The first wanted day follows a trading day: it starts with that day's night session.
	if day, _ := cal.Day(20240201); len(day.Sessions) == 0 || day.Sessions[0].Kind != calendar.KindNight ||
		day.Sessions[0].Start != localMS(t, "Asia/Shanghai", 2024, time.January, 31, 21, 0) {
		t.Fatalf("first wanted day = %+v", day)
	}

	// A range that starts on the first day after the holiday: the dates before it tell that no night session
	// leads into it. Without them the weekday before would be taken as a trading day.
	store = newMemCalendarStore()
	stub.fetches = nil
	cals, err = (&CalendarSyncer{Store: store}).Sync(context.Background(), calendarProviderStub{stub}, []*banexg.Market{rb}, 20240219, 20240229)
	if err != nil {
		t.Fatal(err)
	}
	if first, ok = cals[id].Day(20240219); !ok || first.Sessions[0].Kind != calendar.KindRegular {
		t.Fatalf("range starting after the holiday: first day = %+v", first)
	}
	// A daytime-only product needs no lead: one fetch.
	stub.fetches = nil
	day := &banexg.Market{Symbol: "T2406", ExgReal: "XSGE", TimeZone: "Asia/Shanghai", Sessions: cnDaySessions}
	if _, err = (&CalendarSyncer{Store: newMemCalendarStore()}).Sync(context.Background(), calendarProviderStub{stub}, []*banexg.Market{day}, 20240201, 20240229); err != nil || len(stub.fetches) != 1 {
		t.Fatalf("daytime product: fetches=%+v err=%v", stub.fetches, err)
	}
}

func TestCalendarSyncUsesSymbolAnswerForInstrumentHours(t *testing.T) {
	store := newMemCalendarStore()
	stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "futures"}}
	stub.answer = func(market string, startMS, endMS int64) ([]*banexg.TradingDay, *errs.Error) {
		hours := shanghaiHours // the exchange-wide answer carries hours that are not this product's
		if market == "IF2403" {
			hours = [][2]int{{hm(9, 30), hm(11, 30)}, {hm(13, 0), hm(15, 15)}}
		}
		return weekdayAnswer("Asia/Shanghai", nil, hours, "", "")(market, startMS, endMS)
	}
	m := &banexg.Market{Symbol: "IF2403", ExgReal: "CFFEX", TimeZone: "Asia/Shanghai", Sessions: []banexg.SessionSpec{
		{Kind: banexg.SessionRegular, Start: hm(9, 30), End: hm(11, 30)}, {Kind: banexg.SessionRegular, Start: hm(13, 0), End: hm(15, 15)}}}
	cals, err := (&CalendarSyncer{Store: store}).Sync(context.Background(), calendarProviderStub{stub}, []*banexg.Market{m}, 20240304, 20240308)
	if err != nil {
		t.Fatal(err)
	}
	id, _ := CalendarID(stub.info, m)
	if len(stub.fetches) != 2 || stub.fetches[0].market != "CFFEX" || stub.fetches[1].market != "IF2403" {
		t.Fatalf("fetch order = %+v", stub.fetches)
	}
	if !cals[id].IsOpen(localMS(t, "Asia/Shanghai", 2024, time.March, 4, 15, 10)) || store.covs[id].Source != CalendarSourceProvider {
		t.Fatalf("the exchange-wide hours were used for an instrument with its own hours: %+v", store.covs[id])
	}
}

// An answer that breaks the CalendarProvider contract is not repaired: the calendar comes from the templates and
// says so.
func TestCalendarSyncDiscardsAnswersThatBreakTheContract(t *testing.T) {
	store := newMemCalendarStore()
	conforming := weekdayAnswer("Asia/Shanghai", []string{"2024-01-01"}, shanghaiHours, "", "")
	stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "datavendor"}}
	stub.answer = func(market string, startMS, endMS int64) ([]*banexg.TradingDay, *errs.Error) {
		days, _ := conforming(market, startMS, endMS)
		slices.Reverse(days) // descending
		return days, nil
	}
	cals, err := (&CalendarSyncer{Store: store}).Sync(context.Background(), calendarProviderStub{stub},
		[]*banexg.Market{shanghaiStock("600519.SH")}, 20240101, 20240131)
	if err != nil || cals["XSHG"] == nil || store.covs["XSHG"].Source != CalendarSourceTemplate {
		t.Fatalf("cals=%v cov=%+v err=%v", cals, store.covs["XSHG"], err)
	}
	if len(stub.fetches) != 2 {
		t.Fatalf("exchange and symbol must both be tried before the templates: %+v", stub.fetches)
	}
	if _, ok := cals["XSHG"].Day(20240101); !ok {
		t.Fatal("days of the discarded answer were used")
	}
}

// calendarSpanStub is a provider that declares the dates it knows.
type calendarSpanStub struct {
	calendarProviderStub
	span    *banexg.CalendarSpan
	spanErr *errs.Error
	asked   *[]string
}

func (p calendarSpanStub) FetchCalendarSpan(market string, _ map[string]interface{}) (*banexg.CalendarSpan, *errs.Error) {
	*p.asked = append(*p.asked, market)
	return p.span, p.spanErr
}

func TestCalendarSyncAsksOnlyForTheDeclaredSpan(t *testing.T) {
	ctx := context.Background()
	loc, _ := time.LoadLocation("Asia/Shanghai")
	at := func(y int, mo time.Month, d int) int64 { return time.Date(y, mo, d, 0, 0, 0, 0, loc).UnixMilli() }
	// The source knows 2024-02-01..2024-03-31 and, inside it, a closure of a whole month: longer than any
	// closure the heuristic for providers without a span would accept.
	closed := func(d *banexg.TradingDay) bool { return d.Date >= "2024-02-20" && d.Date <= "2024-03-20" }
	all := weekdayAnswer("Asia/Shanghai", nil, shanghaiHours, "", "")
	newVenue := func(span *banexg.CalendarSpan, spanErr *errs.Error) (calendarSpanStub, *calendarVenueStub, *[]string) {
		stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "datavendor"}}
		stub.answer = func(market string, startMS, endMS int64) ([]*banexg.TradingDay, *errs.Error) {
			days, _ := all(market, startMS, endMS)
			return slices.DeleteFunc(days, closed), nil
		}
		asked := &[]string{}
		return calendarSpanStub{calendarProviderStub{stub}, span, spanErr, asked}, stub, asked
	}
	markets := []*banexg.Market{shanghaiStock("600519.SH")}
	span := &banexg.CalendarSpan{From: "2024-02-01", To: "2024-03-31"}

	// Wanted range inside the span: the long closure is real, the calendar is a provider calendar.
	store := newMemCalendarStore()
	venue, stub, asked := newVenue(span, nil)
	cals, err := (&CalendarSyncer{Store: store}).Sync(ctx, venue, markets, 20240201, 20240331)
	if err != nil {
		t.Fatal(err)
	}
	if cov := store.covs["XSHG"]; cov.Source != CalendarSourceProvider || cov.From != 20240201 || cov.To != 20240331 {
		t.Fatalf("coverage inside the span = %+v", cov)
	}
	if _, ok := cals["XSHG"].Day(20240305); ok {
		t.Fatal("a closure inside the declared span was not taken as real")
	}
	if len(*asked) != 1 || (*asked)[0] != "XSHG" || len(stub.fetches) != 1 {
		t.Fatalf("span asked for %v, fetches %+v", *asked, stub.fetches)
	}

	// Wanted range wider than the span: only the intersection is asked for; the rest comes from the templates
	// and the calendar is marked as such.
	store = newMemCalendarStore()
	venue, stub, _ = newVenue(span, nil)
	cals, err = (&CalendarSyncer{Store: store}).Sync(ctx, venue, markets, 20240101, 20240430)
	if err != nil {
		t.Fatal(err)
	}
	if len(stub.fetches) != 1 || stub.fetches[0] != (calendarFetch{"XSHG", at(2024, 2, 1), at(2024, 4, 1) - 1}) {
		t.Fatalf("fetches = %+v, want the declared span only", stub.fetches)
	}
	if cov := store.covs["XSHG"]; cov.Source != CalendarSourceTemplate || cov.From != 20240101 || cov.To != 20240430 {
		t.Fatalf("coverage beyond the span = %+v", cov)
	}
	if _, ok := cals["XSHG"].Day(20240305); ok {
		t.Fatal("inside the span the provider's closure must win over the templates")
	}
	if _, ok := cals["XSHG"].Day(20240115); !ok {
		t.Fatal("outside the span the templates must fill in")
	}

	// Without session templates only the declared span is covered.
	bare := []*banexg.Market{{Symbol: "X.SH", ExgReal: "XSHG", TimeZone: "Asia/Shanghai"}}
	store = newMemCalendarStore()
	venue, _, _ = newVenue(span, nil)
	if _, err = (&CalendarSyncer{Store: store}).Sync(ctx, venue, bare, 20240101, 20240430); err != nil {
		t.Fatal(err)
	}
	if cov := store.covs["XSHG"]; cov.Source != CalendarSourceProvider || cov.From != 20240201 || cov.To != 20240331 {
		t.Fatalf("coverage without templates = %+v", cov)
	}

	// Wanted range outside the span: the provider is not asked for days at all.
	store = newMemCalendarStore()
	venue, stub, _ = newVenue(span, nil)
	if _, err = (&CalendarSyncer{Store: store}).Sync(ctx, venue, markets, 20230101, 20230131); err != nil {
		t.Fatal(err)
	}
	if len(stub.fetches) != 0 || store.covs["XSHG"].Source != CalendarSourceTemplate {
		t.Fatalf("outside the span: fetches=%+v cov=%+v", stub.fetches, store.covs["XSHG"])
	}

	// An open bound limits nothing on that side.
	store = newMemCalendarStore()
	venue, stub, _ = newVenue(&banexg.CalendarSpan{From: "2024-02-01"}, nil)
	if _, err = (&CalendarSyncer{Store: store}).Sync(ctx, venue, markets, 20240101, 20240430); err != nil {
		t.Fatal(err)
	}
	if len(stub.fetches) != 1 || stub.fetches[0] != (calendarFetch{"XSHG", at(2024, 2, 1), at(2024, 5, 1) - 1}) {
		t.Fatalf("open upper bound: fetches = %+v", stub.fetches)
	}

	// A span that cannot be read says nothing about what the provider knows: its days are not used.
	store = newMemCalendarStore()
	venue, stub, asked = newVenue(nil, errs.NewMsg(errs.CodeRunTime, "span unavailable"))
	if _, err = (&CalendarSyncer{Store: store}).Sync(ctx, venue, markets, 20240201, 20240331); err != nil {
		t.Fatal(err)
	}
	if len(stub.fetches) != 0 || len(*asked) != 2 || store.covs["XSHG"].Source != CalendarSourceTemplate {
		t.Fatalf("unreadable span: fetches=%+v asked=%v cov=%+v", stub.fetches, *asked, store.covs["XSHG"])
	}

	// A provider that implements the interface but declares no bound for a market is treated as one without it.
	store = newMemCalendarStore()
	venue, _, _ = newVenue(nil, nil)
	cals, err = (&CalendarSyncer{Store: store}).Sync(ctx, venue, bare, 20240201, 20240331)
	if err != nil || len(cals) != 0 {
		t.Fatalf("undeclared span with a month-long hole: cals=%v err=%v", cals, err)
	}
}

func TestCalendarSyncDoesNotTrustProviderHoles(t *testing.T) {
	ctx := context.Background()
	markets := []*banexg.Market{shanghaiStock("600519.SH")}
	sync := func(known, knownTo string, from, to int32) (*memCalendarStore, *calendar.Calendar) {
		t.Helper()
		store := newMemCalendarStore()
		stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "datavendor"},
			answer: weekdayAnswer("Asia/Shanghai", nil, shanghaiHours, known, knownTo)}
		cals, err := (&CalendarSyncer{Store: store}).Sync(ctx, calendarProviderStub{stub}, markets, from, to)
		if err != nil {
			t.Fatal(err)
		}
		return store, cals["XSHG"]
	}
	// The provider only knows dates from 2024-03-01: the months before it are not "closed", they are filled
	// from the templates and the calendar is marked as such.
	store, cal := sync("2024-03-01", "", 20240101, 20240331)
	cov := store.covs["XSHG"]
	if cov.Source != CalendarSourceTemplate || cov.From != 20240101 || cov.To != 20240331 {
		t.Fatalf("coverage with a leading hole = %+v", cov)
	}
	if _, ok := cal.Day(20240115); !ok {
		t.Fatal("dates the provider does not know were stored as non-trading days")
	}
	// The provider does not know the future yet: same treatment at the end.
	store, cal = sync("", "2024-01-31", 20240101, 20240331)
	if cov := store.covs["XSHG"]; cov.Source != CalendarSourceTemplate || cov.To != 20240331 {
		t.Fatalf("coverage with a trailing hole = %+v", cov)
	}
	if _, ok := cal.Day(20240315); !ok {
		t.Fatal("future dates the provider does not know were stored as non-trading days")
	}

	// Without session templates nothing can fill the hole: only the part the provider vouches for is covered.
	bare := []*banexg.Market{{Symbol: "VOD.GB", ExgReal: "XLON", TimeZone: "Europe/London"}}
	store = newMemCalendarStore()
	stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "datavendor"},
		answer: weekdayAnswer("Europe/London", nil, [][2]int{{hm(8, 0), hm(16, 30)}}, "", "2024-01-31")}
	cals, err := (&CalendarSyncer{Store: store}).Sync(ctx, calendarProviderStub{stub}, bare, 20240101, 20240331)
	if err != nil {
		t.Fatal(err)
	}
	if cov := store.covs["XLON"]; cov.Source != CalendarSourceProvider || cov.From != 20240101 || cov.To != 20240131 {
		t.Fatalf("trimmed coverage = %+v", cov)
	}
	if cals["XLON"].Covers(localMS(t, "Europe/London", 2024, time.March, 1, 12, 0)) {
		t.Fatal("dates beyond the provider's knowledge are covered")
	}
	// A hole in the middle of an answer discards it; with no templates nothing is stored.
	store = newMemCalendarStore()
	holey := weekdayAnswer("Europe/London", nil, [][2]int{{hm(8, 0), hm(16, 30)}}, "", "")
	stub = &calendarVenueStub{info: &banexg.ExgInfo{ID: "datavendor"}}
	stub.answer = func(market string, startMS, endMS int64) ([]*banexg.TradingDay, *errs.Error) {
		days, _ := holey(market, startMS, endMS)
		return slices.DeleteFunc(days, func(d *banexg.TradingDay) bool { return d.Date >= "2024-02-01" && d.Date <= "2024-02-29" }), nil
	}
	cals, err = (&CalendarSyncer{Store: store}).Sync(ctx, calendarProviderStub{stub}, bare, 20240101, 20240331)
	if err != nil || len(cals) != 0 || len(store.covs) != 0 {
		t.Fatalf("answer with a month-long hole was stored: cals=%v covs=%v err=%v", cals, store.covs, err)
	}
}

func TestCalendarSyncProviderErrorFallsBackToTemplates(t *testing.T) {
	store := newMemCalendarStore()
	stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "broker"},
		answer: func(string, int64, int64) ([]*banexg.TradingDay, *errs.Error) {
			return nil, errs.NewMsg(errs.CodeNotSupport, "no calendar for this market")
		}}
	cals, err := (&CalendarSyncer{Store: store}).Sync(context.Background(), calendarProviderStub{stub},
		[]*banexg.Market{shanghaiStock("600519.SH")}, 20240101, 20240131)
	if err != nil || cals["XSHG"] == nil || store.covs["XSHG"].Source != CalendarSourceTemplate {
		t.Fatalf("cals=%v cov=%+v err=%v", cals, store.covs["XSHG"], err)
	}
	if len(stub.fetches) != 2 || stub.fetches[0].market != "XSHG" || stub.fetches[1].market != "600519.SH" {
		t.Fatalf("exchange code then symbol must be tried: %+v", stub.fetches)
	}
}

func TestCalendarSyncAlwaysOpenAndInvalidInput(t *testing.T) {
	store := newMemCalendarStore()
	venue := &calendarVenueStub{info: &banexg.ExgInfo{ID: "binance", FullDay: true}}
	syncer := &CalendarSyncer{Store: store}
	cals, err := syncer.Sync(context.Background(), venue, []*banexg.Market{{Symbol: "BTC/USDT"}, {Symbol: "ETH/USDT:USDT"}}, 20240101, 20240131)
	if err != nil || len(cals) != 1 || cals[calendar.FullDayID] != calendar.FullDay || store.reads != 0 || len(store.saves) != 0 {
		t.Fatalf("cals=%v reads=%d saves=%d err=%v", cals, store.reads, len(store.saves), err)
	}
	if _, err := syncer.Sync(context.Background(), venue, nil, 20240131, 20240101); err == nil || err.Code != core.ErrBadConfig {
		t.Fatalf("reversed range: %v", err)
	}
	if _, err := syncer.Sync(context.Background(), nil, nil, 20240101, 20240131); err == nil {
		t.Fatal("nil venue accepted")
	}
	if _, err := (&CalendarSyncer{}).Sync(context.Background(), venue, nil, 20240101, 20240131); err == nil {
		t.Fatal("missing store accepted")
	}
}

func TestCalendarLoaderFillsRegistryAndExtendsOnDemand(t *testing.T) {
	store := newMemCalendarStore()
	stub := &calendarVenueStub{info: &banexg.ExgInfo{ID: "datavendor"},
		answer: weekdayAnswer("Asia/Shanghai", []string{"2024-01-01"}, shanghaiHours, "", "2025-12-31")}
	venue := calendarProviderStub{stub}
	loader := NewCalendarLoader(store, nil)
	ctx := context.Background()
	rb := &banexg.Market{Symbol: "rb2405", ExgReal: "XSGE", TimeZone: "Asia/Shanghai", Sessions: rbSessions}
	markets := []*banexg.Market{shanghaiStock("600519.SH"), shanghaiStock("600000.SH"), rb}
	at := func(y int, mo time.Month, d int) int64 { return localMS(t, "Asia/Shanghai", y, mo, d, 10, 0) }

	ids, err := loader.Ensure(ctx, venue, markets, at(2024, 3, 4), at(2024, 3, 8))
	if err != nil {
		t.Fatal(err)
	}
	rbID, _ := CalendarID(stub.info, rb)
	if len(ids) != 3 || ids["600519.SH"] != "XSHG" || ids["600000.SH"] != "XSHG" || ids["rb2405"] != rbID {
		t.Fatalf("symbol calendars = %v", ids)
	}
	if got := loader.Registry().IDs(); !slices.Equal(got, []string{calendar.FullDayID, rbID, "XSHG"}) {
		t.Fatalf("registry = %v", got)
	}
	// Coverage is the whole year widened to full weeks: 2024-01-01 is a Monday, 2024-12-31 a Tuesday.
	if cov := store.covs["XSHG"]; cov.From != 20240101 || cov.To != 20250105 {
		t.Fatalf("coverage = %+v", cov)
	}
	cal, _ := loader.Registry().Get("XSHG")
	for _, tf := range []int{7 * 86400, 30 * 86400, 3 * 86400} {
		if _, _, ok := cal.Bind(int64(tf) * 1000).Bucket(at(2024, 3, 6)); !ok {
			t.Fatalf("bucket of %d s is not answerable inside the loaded year", tf)
		}
	}

	// Covered request: neither the store nor the provider is touched.
	reads, fetches := store.reads, len(stub.fetches)
	if _, err := loader.Ensure(ctx, venue, markets, at(2024, 6, 3), at(2024, 12, 30)); err != nil {
		t.Fatal(err)
	}
	if store.reads != reads || len(stub.fetches) != fetches {
		t.Fatal("a covered request went to the store or the provider")
	}
	// A request beyond the registered coverage extends it by the missing year only.
	saves := len(store.saves)
	if _, err := loader.Ensure(ctx, venue, markets[:1], at(2024, 12, 2), at(2025, 6, 2)); err != nil {
		t.Fatal(err)
	}
	if cov := store.covs["XSHG"]; cov.From != 20240101 || cov.To != 20260104 {
		t.Fatalf("extended coverage = %+v", cov)
	}
	if len(store.saves) != saves+1 || store.saves[saves].From != 20250106 {
		t.Fatalf("extension saved %+v", store.saves[saves:])
	}
	cal, _ = loader.Registry().Get("XSHG")
	if !cal.IsOpen(at(2025, 6, 2)) {
		t.Fatal("registry was not replaced by the extended calendar")
	}

	// A second runtime with its own registry loads from the store without asking the provider again.
	other := NewCalendarLoader(store, calendar.NewRegistry())
	fetches = len(stub.fetches)
	if _, err := other.Ensure(ctx, venue, markets[:1], at(2024, 3, 4), at(2025, 3, 4)); err != nil {
		t.Fatal(err)
	}
	if len(stub.fetches) != fetches {
		t.Fatal("stored coverage was fetched again by another loader")
	}
	if _, ok := loader.Registry().Get(rbID); !ok {
		t.Fatal("registries are not independent")
	}
	if _, ok := other.Registry().Get(rbID); ok {
		t.Fatal("a loader registered a calendar nobody asked it for")
	}
}

func TestCalendarLoaderReportsUncoveredRange(t *testing.T) {
	// No provider and no session templates: nothing can supply the calendar.
	loader := NewCalendarLoader(newMemCalendarStore(), nil)
	venue := &calendarVenueStub{info: &banexg.ExgInfo{ID: "broker"}}
	_, err := loader.Ensure(context.Background(), venue, []*banexg.Market{{Symbol: "EUR/USD"}},
		localMS(t, "UTC", 2024, time.March, 4, 0, 0), localMS(t, "UTC", 2024, time.March, 8, 0, 0))
	if err == nil || err.Code != core.ErrBadConfig || !strings.Contains(err.Short(), "broker:EUR/USD does not cover") {
		t.Fatalf("uncovered calendar: %v", err)
	}
	if _, err := loader.Ensure(context.Background(), venue, nil, 2, 1); err == nil {
		t.Fatal("empty time range accepted")
	}
	// Always-open markets need no coverage.
	crypto := &calendarVenueStub{info: &banexg.ExgInfo{ID: "binance", FullDay: true}}
	ids, err := loader.Ensure(context.Background(), crypto, []*banexg.Market{{Symbol: "BTC/USDT"}}, 1, 2)
	if err != nil || ids["BTC/USDT"] != calendar.FullDayID {
		t.Fatalf("ids=%v err=%v", ids, err)
	}
}
