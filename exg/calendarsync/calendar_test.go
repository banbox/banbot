package calendarsync

import (
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banexg"
)

const (
	mon2fri = uint8(0b0111110)
	sunday  = uint8(1 << time.Sunday)
)

func hm(h, m int) int { return h*60 + m }

func localMS(t *testing.T, tz string, y int, mo time.Month, d, h, mi int) int64 {
	t.Helper()
	loc, err := time.LoadLocation(tz)
	if err != nil {
		t.Fatal(err)
	}
	return time.Date(y, mo, d, h, mi, 0, 0, loc).UnixMilli()
}

// Session templates as the adapters fill them (see doc/project/03_exchange_goods.md).
var (
	cnDaySessions = []banexg.SessionSpec{
		{Kind: banexg.SessionRegular, Start: hm(9, 0), End: hm(10, 15)},
		{Kind: banexg.SessionRegular, Start: hm(10, 30), End: hm(11, 30)},
		{Kind: banexg.SessionRegular, Start: hm(13, 30), End: hm(15, 0)},
	}
	rbSessions = append([]banexg.SessionSpec{{Kind: banexg.SessionNight, Start: hm(21, 0), End: hm(23, 0)}}, cnDaySessions...)
	auSessions = append([]banexg.SessionSpec{{Kind: banexg.SessionNight, Start: hm(21, 0), End: hm(26, 30)}}, cnDaySessions...)
)

func TestCalendarTemplatesCanonicalForm(t *testing.T) {
	got, err := CalendarTemplates([]banexg.SessionSpec{
		{Kind: banexg.SessionRegular, Start: hm(13, 0), End: hm(15, 0)},
		{Kind: banexg.SessionRegular, Start: hm(9, 30), End: hm(11, 30)},
		{Kind: banexg.SessionNight, Start: hm(21, 0), End: hm(26, 30)},
	})
	want := []calendar.Template{
		{Kind: calendar.KindNight, Start: hm(21, 0), End: hm(26, 30)},
		{Kind: calendar.KindRegular, Days: mon2fri, Start: hm(9, 30), End: hm(11, 30)},
		{Kind: calendar.KindRegular, Days: mon2fri, Start: hm(13, 0), End: hm(15, 0)},
	}
	if err != nil || !reflect.DeepEqual(got, want) {
		t.Fatalf("got %+v err=%v", got, err)
	}

	// One session from Monday 00:00 to Friday 22:00 is five trading days, not one.
	week, err := CalendarTemplates([]banexg.SessionSpec{{Kind: banexg.SessionRegular, Days: 1 << time.Monday, Start: 0, End: 7080}})
	want = []calendar.Template{
		{Kind: calendar.KindRegular, Days: 1 << time.Friday, Start: 0, End: hm(22, 0)},
		{Kind: calendar.KindRegular, Days: 0b0011110, Start: 0, End: 1440},
	}
	if err != nil || !reflect.DeepEqual(week, want) {
		t.Fatalf("multi-day session: %+v err=%v", week, err)
	}
	// The same schedule spelled day by day, with a wrap past Saturday for the weekday rotation.
	daily, _ := CalendarTemplates([]banexg.SessionSpec{
		{Kind: banexg.SessionRegular, Days: 0b0011110, Start: 0, End: 1440},
		{Kind: banexg.SessionRegular, Days: 1 << time.Thursday, Start: 1440, End: 1440 + hm(22, 0)},
	})
	if !reflect.DeepEqual(daily, week) || CalendarTemplateJSON("UTC", daily) != CalendarTemplateJSON("UTC", week) {
		t.Fatalf("equal schedules differ: %+v vs %+v", daily, week)
	}
	wrap, _ := CalendarTemplates([]banexg.SessionSpec{{Kind: banexg.SessionRegular, Days: 1 << time.Saturday, Start: hm(23, 0), End: hm(25, 0)}})
	want = []calendar.Template{
		{Kind: calendar.KindRegular, Days: sunday, Start: 0, End: 60},
		{Kind: calendar.KindRegular, Days: 1 << time.Saturday, Start: hm(23, 0), End: 1440},
	}
	if !reflect.DeepEqual(wrap, want) {
		t.Fatalf("saturday wrap: %+v", wrap)
	}

	for _, bad := range []banexg.SessionSpec{
		{Kind: "lunch", Start: 0, End: 60}, {Kind: banexg.SessionRegular, Start: 60, End: 60},
		{Kind: banexg.SessionRegular, Start: -1, End: 60}, {Kind: banexg.SessionRegular, Days: 0x80, Start: 0, End: 60},
	} {
		if _, err := CalendarTemplates([]banexg.SessionSpec{bad}); err == nil {
			t.Fatalf("invalid template accepted: %+v", bad)
		}
	}
	// Only bar-forming kinds take part in the identity.
	withExt, _ := CalendarTemplates([]banexg.SessionSpec{
		{Kind: banexg.SessionRegular, Start: 570, End: 960}, {Kind: banexg.SessionPre, Start: 240, End: 570},
		{Kind: banexg.SessionPost, Start: 960, End: 1200}})
	plain, _ := CalendarTemplates([]banexg.SessionSpec{{Kind: banexg.SessionRegular, Start: 570, End: 960}})
	if len(withExt) != 3 || CalendarTemplateJSON("America/New_York", withExt) != CalendarTemplateJSON("America/New_York", plain) {
		t.Fatal("pre-market and after-hours sessions must not change the schedule identity")
	}
	if CalendarTemplateJSON("UTC", nil) != "" || CalendarTemplateJSON("America/New_York", plain) == CalendarTemplateJSON("UTC", plain) {
		t.Fatal("identity must be empty without bar sessions and depend on the time zone")
	}
}

func TestCalendarRefOfDerivesIDsFromMarketData(t *testing.T) {
	crypto := &banexg.ExgInfo{ID: "binance", FullDay: true, NoHoliday: true}
	broker := &banexg.ExgInfo{ID: "broker"}
	id := func(info *banexg.ExgInfo, m *banexg.Market) string {
		t.Helper()
		got, err := CalendarID(info, m)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	if got := id(crypto, &banexg.Market{Symbol: "BTC/USDT:USDT"}); got != calendar.FullDayID {
		t.Fatalf("always-open venue: %s", got)
	}

	aapl := &banexg.Market{Symbol: "AAPL.US"}
	banexg.SetMic(aapl, "XNAS")
	ref, err := CalendarRefOf(broker, aapl)
	if err != nil || ref.ID != "XNAS" || !ref.ExchangeWide || ref.TZ != "America/New_York" || ref.Exchange != "XNAS" ||
		ref.Symbol != "AAPL.US" || ref.Template == "" {
		t.Fatalf("exchange default: %+v err=%v", ref, err)
	}
	// Venues that add pre-market and after-hours templates still use the exchange calendar.
	ext := &banexg.Market{Symbol: "MSFT.US"}
	banexg.SetMic(ext, "XNAS")
	ext.Sessions = append(append([]banexg.SessionSpec{}, ext.Sessions...),
		banexg.SessionSpec{Kind: banexg.SessionPre, Start: banexg.USPreStartMin, End: banexg.USOpenMin},
		banexg.SessionSpec{Kind: banexg.SessionPost, Start: banexg.USCloseMin, End: banexg.USPostEndMin})
	if got := id(broker, ext); got != "XNAS" {
		t.Fatalf("extended hours changed the calendar: %s", got)
	}
	// An overnight session is bar-forming: such instruments get their own calendar on the same exchange.
	night := &banexg.Market{Symbol: "NVDA.US"}
	banexg.SetMic(night, "XNAS")
	night.Sessions = append(append([]banexg.SessionSpec{}, night.Sessions...),
		banexg.SessionSpec{Kind: banexg.SessionNight, Days: 0x1f, Start: hm(21, 0), End: hm(28, 0)})
	nightRef, _ := CalendarRefOf(broker, night)
	if !strings.HasPrefix(nightRef.ID, "XNAS@") || len(nightRef.ID) != len("XNAS@")+10 || nightRef.ExchangeWide {
		t.Fatalf("overnight schedule: %+v", nightRef)
	}
	if again := id(&banexg.ExgInfo{ID: "other"}, night); again != nightRef.ID {
		t.Fatalf("id is not deterministic across venues: %s vs %s", again, nightRef.ID)
	}

	hk := &banexg.Market{Symbol: "0700.HK"}
	banexg.SetMic(hk, "XHKG")
	if got := id(broker, hk); got != "XHKG" {
		t.Fatalf("HK stock: %s", got)
	}

	// A segment that keeps its parent's holidays: KOSDAQ is listed on XKOS and names XKRX as its calendar, so it
	// shares the calendar of KOSPI issues and the provider is asked for XKRX.
	kosdaq := &banexg.Market{Symbol: "247540.KQ", ExgReal: "XKOS", Calendar: "XKRX", TimeZone: "Asia/Seoul"}
	kospi := &banexg.Market{Symbol: "005930.KS", ExgReal: "XKRX", TimeZone: "Asia/Seoul"}
	if ref, err := CalendarRefOf(broker, kosdaq); err != nil || ref.ID != "XKRX" || ref.Exchange != "XKRX" || !ref.ExchangeWide || ref.ID != id(broker, kospi) {
		t.Fatalf("KOSDAQ calendar: %+v %v", ref, err)
	}
	// An index without a listing exchange follows the calendar the venue names for it.
	if ref, err := CalendarRefOf(broker, &banexg.Market{Symbol: ".HSI.HK", Calendar: "XHKG", TimeZone: "Asia/Hong_Kong"}); err != nil || ref.ID != "XHKG" || ref.Exchange != "XHKG" {
		t.Fatalf("index calendar: %+v %v", ref, err)
	}

	// Futures: no registered exchange default, so the id always carries the schedule. banexg adapters name the
	// exchange by MIC; a code it knows is still read as the same exchange. Products with another night session differ.
	rbCode := &banexg.Market{Symbol: "rb2601", ExgReal: "SHFE", TimeZone: "Asia/Shanghai", Sessions: rbSessions}
	rbMic := &banexg.Market{Symbol: "rb2605", ExgReal: "XSGE", TimeZone: "Asia/Shanghai", Sessions: rbSessions}
	au := &banexg.Market{Symbol: "au2606", ExgReal: "XSGE", TimeZone: "Asia/Shanghai", Sessions: auSessions}
	ifut := &banexg.Market{Symbol: "IF2601", ExgReal: "CFFEX", TimeZone: "Asia/Shanghai", Sessions: []banexg.SessionSpec{
		{Kind: banexg.SessionRegular, Start: hm(9, 30), End: hm(11, 30)}, {Kind: banexg.SessionRegular, Start: hm(13, 0), End: hm(15, 0)}}}
	rbID, auID, ifID := id(broker, rbCode), id(broker, au), id(broker, ifut)
	if !strings.HasPrefix(rbID, "XSGE@") || rbID != id(broker, rbMic) || auID == rbID || !strings.HasPrefix(auID, "XSGE@") ||
		!strings.HasPrefix(ifID, "CCFX@") {
		t.Fatalf("futures ids: rb=%s rb(mic)=%s au=%s if=%s", rbID, id(broker, rbMic), auID, ifID)
	}

	// An instrument without a listing exchange that follows an exchange's holidays (an index) uses that
	// exchange's calendar, and the provider is asked with it.
	index := &banexg.Market{Symbol: "000300.CSI", Calendar: "XSHG"}
	if ref, err := CalendarRefOf(broker, index); err != nil || ref.ID != "XSHG" || !ref.ExchangeWide || ref.Exchange != "XSHG" {
		t.Fatalf("followed calendar: %+v err=%v", ref, err)
	}
	// The provider is asked with the adapter's own spelling of the exchange, the id uses the MIC.
	if ref, _ := CalendarRefOf(broker, rbCode); ref.Exchange != "SHFE" || !strings.HasPrefix(ref.ID, "XSGE@") {
		t.Fatalf("exchange code: %+v", ref)
	}
	// An exchange banexg cannot name as a MIC keeps the spelling it was reported with.
	if got := id(broker, &banexg.Market{Symbol: "X", ExgReal: "otc-pool"}); got != "otc-pool" {
		t.Fatalf("unknown exchange code: %s", got)
	}

	// No listing exchange: the venue scopes the calendar.
	fx := &banexg.Market{Symbol: "EUR/USD", TimeZone: "UTC",
		Sessions: []banexg.SessionSpec{{Kind: banexg.SessionRegular, Days: 1 << time.Monday, Start: 0, End: 7080}}}
	if got := id(broker, fx); !strings.HasPrefix(got, "broker@") {
		t.Fatalf("venue-scoped schedule: %s", got)
	}
	// Unknown sessions: one calendar per exchange, or per instrument when there is no exchange either.
	if got := id(broker, &banexg.Market{Symbol: "VOD.GB", ExgReal: "XLON", TimeZone: "Europe/London"}); got != "XLON" {
		t.Fatalf("unknown sessions on an exchange: %s", got)
	}
	if got := id(broker, &banexg.Market{Symbol: "EUR/USD"}); got != "broker:EUR/USD" {
		t.Fatalf("unknown sessions without an exchange: %s", got)
	}
	// Sessions without a regular or night kind say nothing about bars.
	if got := id(broker, &banexg.Market{Symbol: "X", ExgReal: "XLON", Sessions: []banexg.SessionSpec{{Kind: banexg.SessionPre, Start: 0, End: 60}}}); got != "XLON" {
		t.Fatalf("pre-market only: %s", got)
	}

	for _, bad := range []*banexg.Market{nil, {Symbol: ""}, {Symbol: "X", TimeZone: "Mars/Olympus"},
		{Symbol: "X", Sessions: []banexg.SessionSpec{{Kind: "x", Start: 0, End: 1}}}} {
		if _, err := CalendarRefOf(broker, bad); err == nil {
			t.Fatalf("invalid market accepted: %+v", bad)
		}
	}
	if _, err := CalendarRefOf(nil, &banexg.Market{Symbol: "X"}); err == nil {
		t.Fatal("market without sessions, exchange and venue accepted")
	}
}

func tradingDay(date string, half bool, sessions ...*banexg.TradingSession) *banexg.TradingDay {
	return &banexg.TradingDay{Date: date, HalfDay: half, Sessions: sessions}
}

func TestCalendarDaysKeepsConformingListing(t *testing.T) {
	const tz = "Asia/Shanghai"
	ms := func(d, h, m int) int64 { return localMS(t, tz, 2024, time.January, d, h, m) }
	day := func(d int) []*banexg.TradingSession {
		return []*banexg.TradingSession{{Kind: banexg.SessionRegular, Start: ms(d, 9, 0), End: ms(d, 11, 30)},
			{Kind: banexg.SessionRegular, Start: ms(d, 13, 30), End: ms(d, 15, 0)}}
	}
	// Friday's night session is listed under Monday 2024-01-08, the day it settles in.
	monday := append([]*banexg.TradingSession{{Kind: banexg.SessionNight, Start: ms(5, 21, 0), End: ms(6, 2, 30)}}, day(8)...)
	friday := append([]*banexg.TradingSession{{Kind: banexg.SessionNight, Start: ms(4, 21, 0), End: ms(5, 2, 30)}}, day(5)...)
	got, err := CalendarDays([]*banexg.TradingDay{tradingDay("2024-01-05", true, friday...), tradingDay("2024-01-08", false, monday...)}, tz)
	if err != nil || len(got) != 2 || got[0].Date != 20240105 || got[1].Date != 20240108 || !got[0].HalfDay || got[1].HalfDay {
		t.Fatalf("days = %+v err=%v", got, err)
	}
	if len(got[1].Sessions) != 3 || got[1].Sessions[0] != (calendar.Session{Kind: calendar.KindNight, Start: ms(5, 21, 0), End: ms(6, 2, 30)}) ||
		len(got[0].Sessions) != 3 {
		t.Fatalf("sessions were not kept as listed: %+v", got)
	}
	cal, err := calendar.New(got, tz, nil)
	if err != nil {
		t.Fatal(err)
	}
	if date, ok := cal.TradingDay(ms(5, 22, 0)); !ok || date != 20240108 {
		t.Fatalf("Friday 22:00 trading day = %d %v, want 20240108", date, ok)
	}
}

// Listings that break the CalendarProvider contract are rejected with the violation, never repaired: bringing
// an answer into shape is the adapter's job (banexg.NormCalendar), where the source's conventions are known.
func TestCalendarDaysRejectsContractViolations(t *testing.T) {
	const tz = "Asia/Shanghai"
	ms := func(d, h, m int) int64 { return localMS(t, tz, 2024, time.January, d, h, m) }
	regular := func(d int) *banexg.TradingSession {
		return &banexg.TradingSession{Kind: banexg.SessionRegular, Start: ms(d, 9, 0), End: ms(d, 15, 0)}
	}
	utc := func(d, h int) int64 { return time.Date(2025, 12, d, h, 0, 0, 0, time.UTC).UnixMilli() }
	multiDay := []*banexg.TradingDay{
		tradingDay("2025-12-22", false, &banexg.TradingSession{Kind: banexg.SessionRegular, Start: utc(22, 0), End: utc(25, 0)}),
		tradingDay("2025-12-26", false, &banexg.TradingSession{Kind: banexg.SessionRegular, Start: utc(26, 0), End: utc(26, 22)}),
	}
	for _, c := range []struct {
		name, tz, reason string
		raw              []*banexg.TradingDay
	}{
		{"night session under its start date", tz, "night session is listed under its start date", []*banexg.TradingDay{
			tradingDay("2024-01-04", false, regular(4), &banexg.TradingSession{Kind: banexg.SessionNight, Start: ms(4, 21, 0), End: ms(4, 23, 0)}),
			tradingDay("2024-01-05", false, regular(5))}},
		{"session through midnight", "UTC", "leaves the date", multiDay},
		{"descending days", tz, "is not after", []*banexg.TradingDay{tradingDay("2024-01-05", false, regular(5)), tradingDay("2024-01-04", false, regular(4))}},
		{"day listed twice", tz, "is not after", []*banexg.TradingDay{tradingDay("2024-01-04", false, regular(4)), tradingDay("2024-01-04", false, regular(4))}},
		{"touching sessions of one kind", tz, "overlap or touch", []*banexg.TradingDay{tradingDay("2024-01-04", false,
			&banexg.TradingSession{Kind: banexg.SessionRegular, Start: ms(4, 9, 0), End: ms(4, 11, 0)},
			&banexg.TradingSession{Kind: banexg.SessionRegular, Start: ms(4, 11, 0), End: ms(4, 15, 0)})}},
		{"days with and without sessions", tz, "have no sessions", []*banexg.TradingDay{tradingDay("2024-01-04", false, regular(4)), tradingDay("2024-01-05", false)}},
		{"unknown kind", tz, "unknown session kind", []*banexg.TradingDay{tradingDay("2024-01-04", false, &banexg.TradingSession{Kind: "lunch", Start: ms(4, 9, 0), End: ms(4, 10, 0)})}},
		{"reversed session", tz, "ends before it starts", []*banexg.TradingDay{tradingDay("2024-01-04", false, &banexg.TradingSession{Kind: banexg.SessionRegular, Start: ms(4, 10, 0), End: ms(4, 9, 0)})}},
		{"date with a time part", tz, "invalid trading date", []*banexg.TradingDay{tradingDay("2024-01-04 00:00:00", false, regular(4))}},
		{"compact date", tz, "invalid trading date", []*banexg.TradingDay{tradingDay("20240104", false, regular(4))}},
		{"nil day", tz, "nil day", []*banexg.TradingDay{nil}},
	} {
		if got, err := CalendarDays(c.raw, c.tz); err == nil || got != nil || !strings.Contains(err.Error(), c.reason) {
			t.Errorf("%s: days=%+v err=%v, want a violation naming %q", c.name, got, err, c.reason)
		}
	}
	// The adapter-side normalisation turns the multi-day listing into one this side accepts as it is.
	normed, nerr := banexg.NormCalendar(multiDay, time.UTC)
	if nerr != nil {
		t.Fatal(nerr)
	}
	got, err := CalendarDays(normed, "UTC")
	if err != nil || len(got) != 4 || got[1].Date != 20251223 || got[1].Sessions[0] != (calendar.Session{Kind: calendar.KindRegular, Start: utc(23, 0), End: utc(24, 0)}) {
		t.Fatalf("normalised listing = %+v err=%v", got, err)
	}
	if _, err := calendar.New(got, "UTC", nil); err != nil {
		t.Fatal(err)
	}
}

func TestCalendarDaysDatesOnly(t *testing.T) {
	dates, err := CalendarDays([]*banexg.TradingDay{tradingDay("2024-01-02", false), tradingDay("2024-01-03", true)}, "Asia/Shanghai")
	if err != nil || len(dates) != 2 || dates[0].Date != 20240102 || dates[0].Sessions != nil || !dates[1].HalfDay {
		t.Fatalf("dates only = %+v err=%v", dates, err)
	}
	if _, err := CalendarDays(nil, "Mars/Olympus"); err == nil {
		t.Fatal("unknown time zone accepted")
	}
	if got, err := CalendarDays(nil, "UTC"); err != nil || len(got) != 0 {
		t.Fatalf("empty answer = %+v err=%v", got, err)
	}
}
