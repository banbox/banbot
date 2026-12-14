package calendarsync

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banexg"
)

// This file converts banexg calendar data into the calendar package's types and derives the calendar id of a
// market. It holds no venue or market names: every decision is made from the fields banexg fills in.

const (
	minutesPerDay = 1440
	weekdayMask   = 0b0111110 // Monday..Friday, bit i = time.Weekday(i)
)

// calendarBarKinds are the session kinds that form bars (the calendar package's default). Only they decide
// which calendar an instrument uses; pre-market, after-hours and auction sessions do not change bucketing.
var calendarBarKinds = map[string]bool{calendar.KindRegular: true, calendar.KindNight: true}

var calendarKinds = map[string]bool{
	calendar.KindPre: true, calendar.KindOpenAuc: true, calendar.KindRegular: true,
	calendar.KindCloseAuc: true, calendar.KindPost: true, calendar.KindNight: true,
}

// CalendarTemplates converts banexg session templates (Market.Sessions) into the canonical calendar templates:
//
//   - a day session (any kind but night) without a weekday mask gets the explicit Monday..Friday mask;
//   - a day session that runs past local midnight is cut at every midnight, each piece moving to the weekday it
//     trades on, so that every trading date carries its own sessions (a Monday 00:00 - Friday 22:00 session
//     becomes five daily sessions instead of one trading day per week);
//   - night sessions are kept whole: they belong to the next trading day whatever their length;
//   - pieces with the same kind and clock times are merged into one template with a combined weekday mask, and
//     the result is sorted, so equal schedules have equal templates however the venue spelled them.
func CalendarTemplates(sessions []banexg.SessionSpec) ([]calendar.Template, error) {
	type atom struct {
		kind       string
		start, end int
	}
	dayMasks := make(map[atom]uint8)
	var res []calendar.Template
	for _, s := range sessions {
		if !calendarKinds[s.Kind] {
			return nil, fmt.Errorf("unknown session kind %q", s.Kind)
		}
		if s.Start < 0 || s.End <= s.Start || s.Days > 0x7f || s.End-s.Start > 7*minutesPerDay {
			return nil, fmt.Errorf("invalid %s session template %d-%d days=%#x", s.Kind, s.Start, s.End, s.Days)
		}
		if s.Kind == calendar.KindNight {
			t := calendar.Template{Kind: s.Kind, Days: s.Days, Start: s.Start, End: s.End}
			if !slices.Contains(res, t) {
				res = append(res, t)
			}
			continue
		}
		mask := s.Days
		if mask == 0 {
			mask = weekdayMask
		}
		for shift := s.Start / minutesPerDay; shift*minutesPerDay < s.End; shift++ {
			a := atom{s.Kind, max(s.Start, shift*minutesPerDay) - shift*minutesPerDay,
				min(s.End, (shift+1)*minutesPerDay) - shift*minutesPerDay}
			dayMasks[a] |= rotateWeekdays(mask, shift)
		}
	}
	for a, mask := range dayMasks {
		res = append(res, calendar.Template{Kind: a.kind, Days: mask, Start: a.start, End: a.end})
	}
	slices.SortFunc(res, func(a, b calendar.Template) int {
		if c := strings.Compare(a.Kind, b.Kind); c != 0 {
			return c
		}
		if a.Start != b.Start {
			return a.Start - b.Start
		}
		if a.End != b.End {
			return a.End - b.End
		}
		return int(a.Days) - int(b.Days)
	})
	return res, nil
}

// rotateWeekdays moves every weekday of a mask n days later.
func rotateWeekdays(mask uint8, n int) uint8 {
	n %= 7
	return (mask<<n | mask>>(7-n)) & 0x7f
}

type templateJSON struct {
	Kind  string `json:"kind"`
	Days  uint8  `json:"days"`
	Start int    `json:"start"`
	End   int    `json:"end"`
}

// CalendarTemplateJSON is the canonical text of the bar-forming (regular and night) templates of a schedule
// in a time zone. It is what a calendar id is hashed from and what CalendarCoverage.Template stores; "" when
// there is no bar-forming template.
func CalendarTemplateJSON(tz string, templates []calendar.Template) string {
	var doc struct {
		TZ       string         `json:"tz"`
		Sessions []templateJSON `json:"sessions"`
	}
	doc.TZ = tz
	for _, t := range templates {
		if calendarBarKinds[t.Kind] {
			doc.Sessions = append(doc.Sessions, templateJSON{t.Kind, t.Days, t.Start, t.End})
		}
	}
	if len(doc.Sessions) == 0 {
		return ""
	}
	data, _ := json.Marshal(doc)
	return string(data)
}

// CalendarRef says which calendar a market uses and how to obtain its days.
type CalendarRef struct {
	// ID is the calendar id; calendar.FullDayID for markets that are always open.
	ID string
	TZ string // IANA zone of trading dates and of Sessions
	// Sessions are the canonical session templates of the market (every kind), nil when unknown.
	Sessions []calendar.Template
	// Template is CalendarTemplateJSON of Sessions: the identity of the schedule, "" when unknown.
	Template string
	// Exchange is what a CalendarProvider is asked with for the exchange-wide calendar: Market.Calendar (the MIC
	// of the exchange whose holidays the instrument follows) when the adapter set it, else Market.ExgReal, the
	// listing exchange (an ISO 10383 MIC on every banexg adapter). "" when there is neither.
	Exchange string
	// Symbol is the market the ref was derived from: the argument for a per-instrument provider calendar.
	Symbol string
	// ExchangeWide is set when ID is the bare exchange code: every instrument of the exchange with the
	// default hours shares the calendar, so an exchange-wide provider answer describes it.
	ExchangeWide bool
}

// CalendarRefOf derives the calendar of a market from the fields banexg fills in. The exchange of the calendar
// is Market.CalendarMIC(): the ISO 10383 MIC of the exchange whose holidays the instrument follows (Market.Calendar
// when the adapter set it, else the listing exchange). banexg adapters fill ExgReal with the MIC, so every venue of
// an exchange agrees on the id (a segment that shares its parent's holidays names the parent in Market.Calendar:
// KOSDAQ is listed on XKOS and follows XKRX); an ExgReal that is not a MIC is used as it is. The rule, in order:
//
//  1. The market has no bar-forming session template (Market.Sessions holds no regular or night session):
//     a venue whose ExgInfo.FullDay is set trades around the clock, the id is calendar.FullDayID; otherwise the
//     schedule is unknown: the id is the exchange when there is one, assuming one calendar per exchange, else
//     "<venue id>:<symbol>", a calendar of its own, because nothing says which other instruments share its hours.
//  2. The market has session templates and an exchange whose registered default sessions (banexg.MicOf) are the
//     same bar-forming schedule in the same time zone: the id is the exchange.
//  3. Otherwise the id is "<base>@<hash>": base is the exchange, or the venue id for instruments without one,
//     and hash is the first 10 hex digits of the SHA-256 of CalendarTemplateJSON. Instruments with the same
//     hours on the same exchange share a calendar; products whose night session differs get their own. banexg
//     names the exchange of a calendar, not the schedule of an instrument, so this part stays here.
func CalendarRefOf(info *banexg.ExgInfo, market *banexg.Market) (CalendarRef, error) {
	if market == nil || market.Symbol == "" {
		return CalendarRef{}, fmt.Errorf("calendar: market with a symbol is required")
	}
	ref := CalendarRef{TZ: market.TimeZone, Exchange: market.Calendar, Symbol: market.Symbol}
	if ref.Exchange == "" {
		ref.Exchange = market.ExgReal
	}
	if ref.TZ == "" {
		ref.TZ = "UTC"
	}
	if _, err := time.LoadLocation(ref.TZ); err != nil {
		return CalendarRef{}, fmt.Errorf("calendar: market %s: time zone %q: %w", market.Symbol, ref.TZ, err)
	}
	templates, err := CalendarTemplates(market.Sessions)
	if err != nil {
		return CalendarRef{}, fmt.Errorf("calendar: market %s: %w", market.Symbol, err)
	}
	code := market.CalendarMIC()
	if code == "" {
		code = market.ExgReal
	}
	identity := CalendarTemplateJSON(ref.TZ, templates)
	if identity == "" {
		switch {
		case info != nil && info.FullDay:
			ref.ID = calendar.FullDayID
			ref.TZ = "UTC"
		case code != "":
			ref.ID, ref.ExchangeWide = code, true
		case info != nil && info.ID != "":
			ref.ID = info.ID + ":" + market.Symbol
		default:
			return CalendarRef{}, fmt.Errorf("calendar: market %s has neither sessions, an exchange nor a venue id", market.Symbol)
		}
		return ref, nil
	}
	ref.Sessions, ref.Template = templates, identity
	if mic := banexg.MicOf(code); mic != nil && len(mic.Sessions) > 0 {
		if def, err := CalendarTemplates(mic.Sessions); err == nil && CalendarTemplateJSON(mic.TimeZone, def) == identity {
			ref.ID, ref.ExchangeWide = code, true
			return ref, nil
		}
	}
	base := code
	if base == "" && info != nil {
		base = info.ID
	}
	if base == "" {
		return CalendarRef{}, fmt.Errorf("calendar: market %s has neither an exchange nor a venue id", market.Symbol)
	}
	sum := sha256.Sum256([]byte(identity))
	ref.ID = base + "@" + hex.EncodeToString(sum[:5])
	return ref, nil
}

// CalendarID returns the calendar id of a market (see CalendarRefOf).
func CalendarID(info *banexg.ExgInfo, market *banexg.Market) (string, error) {
	ref, err := CalendarRefOf(info, market)
	return ref.ID, err
}

// CalendarTemplateSpec is the template spec of a market for a date range: the fallback when no provider
// calendar exists. Weekends are skipped; holidays and half days are unknown.
func CalendarTemplateSpec(ref CalendarRef, from, to int32) calendar.TemplateSpec {
	return calendar.TemplateSpec{Sessions: ref.Sessions, TZ: ref.TZ, From: from, To: to}
}

// CalendarDays converts the trading days of a banexg.CalendarProvider into calendar days in the zone tz.
//
// The answer must keep the CalendarProvider contract, which is what the calendar package needs: days ascending
// and unique, sessions sorted and listed under the trading day they settle in (a night session before the day
// sessions of its day, every other session inside its local date), no overlapping sessions of one kind, and
// either every day with sessions or none. banexg.CheckCalendar verifies it; an answer that breaks it is an
// error that names the violation, never repaired here. Days without sessions carry dates only and the caller
// supplies the sessions (see calendarFromDates).
func CalendarDays(days []*banexg.TradingDay, tz string) ([]calendar.Day, error) {
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return nil, fmt.Errorf("calendar: time zone %q: %w", tz, err)
	}
	if bad := banexg.CheckCalendar(days, loc); bad != nil {
		return nil, fmt.Errorf("provider answer breaks the CalendarProvider contract: %s", bad.Short())
	}
	res := make([]calendar.Day, len(days))
	for i, d := range days {
		date, _ := parseDashedDate(d.Date) // a valid date, CheckCalendar parsed it
		res[i] = calendar.Day{Date: date, HalfDay: d.HalfDay}
		for _, s := range d.Sessions {
			res[i].Sessions = append(res[i].Sessions, calendar.Session{Kind: s.Kind, Start: s.Start, End: s.End})
		}
	}
	return res, nil
}

// parseDashedDate parses "YYYY-MM-DD" into YYYYMMDD.
func parseDashedDate(text string) (int32, bool) {
	t, err := time.Parse(time.DateOnly, text)
	if err != nil {
		return 0, false
	}
	return int32(t.Year()*10000 + int(t.Month())*100 + t.Day()), true
}
