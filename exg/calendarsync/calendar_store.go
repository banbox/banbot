package calendarsync

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banexg/errs"
)

// Sources of the days of a stored calendar.
const (
	// CalendarSourceProvider: dated days from a banexg.CalendarProvider; holidays and half days are known.
	CalendarSourceProvider = "provider"
	// CalendarSourceTemplate: recurring sessions expanded over weekdays; holidays and half days are unknown, so
	// some listed days did not trade.
	CalendarSourceTemplate = "template"
)

// CalendarCoverage is the stored state of one calendar: the inclusive date range (YYYYMMDD in TZ) its day list
// is complete for, and where the days came from. Dates inside the range that have no stored day are non-trading
// days.
type CalendarCoverage struct {
	ID        string
	TZ        string // IANA zone of the trading dates
	From, To  int32
	Source    string // CalendarSourceProvider or CalendarSourceTemplate
	Template  string // JSON of the session templates the calendar stands for (CalendarTemplateJSON); "" when unknown
	UpdatedMS int64
}

// CalendarUpdate is one write to a calendar: Days is the complete list of trading days of From..To.
type CalendarUpdate struct {
	ID       string
	TZ       string
	Source   string
	Template string
	From, To int32
	Days     []calendar.Day
}

// CalendarStore persists calendars. orm.CalendarStore is the database implementation.
type CalendarStore interface {
	// GetCalendarCoverage returns nil when the calendar is not stored.
	GetCalendarCoverage(ctx context.Context, id string) (*CalendarCoverage, *errs.Error)
	// ListCalendarCoverage returns every stored calendar, ascending by id.
	ListCalendarCoverage(ctx context.Context) ([]*CalendarCoverage, *errs.Error)
	// GetCalendarDays returns the trading days with from <= Date <= to, ascending.
	GetCalendarDays(ctx context.Context, id string, from, to int32) ([]calendar.Day, *errs.Error)
	// SaveCalendar replaces the days of up.From..up.To and returns the resulting coverage. The range must
	// touch or overlap the stored coverage (the result stays one contiguous range) or contain it. Writing the
	// same content again writes nothing.
	SaveCalendar(ctx context.Context, up *CalendarUpdate) (*CalendarCoverage, *errs.Error)
}

// MergeCalendarCoverage returns the coverage that results from applying up to old (nil when nothing is stored).
// The stored range only ever grows: up must touch, overlap or contain it. The time zone and template may only
// change when up contains the whole old range. A calendar that mixes sources is a template calendar, because
// holidays are unknown for part of it.
func MergeCalendarCoverage(old *CalendarCoverage, up *CalendarUpdate) (*CalendarCoverage, *errs.Error) {
	if up == nil || up.ID == "" || up.ID == calendar.FullDayID {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar update needs an id other than %q", calendar.FullDayID)
	}
	if up.Source != CalendarSourceProvider && up.Source != CalendarSourceTemplate {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar %s: unknown source %q", up.ID, up.Source)
	}
	fromZ, ok1 := dateEpochDay(up.From)
	toZ, ok2 := dateEpochDay(up.To)
	if !ok1 || !ok2 || fromZ > toZ {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar %s: invalid date range %d-%d", up.ID, up.From, up.To)
	}
	res := &CalendarCoverage{ID: up.ID, TZ: up.TZ, From: up.From, To: up.To, Source: up.Source, Template: up.Template}
	if old == nil || (up.From <= old.From && up.To >= old.To) {
		return res, nil
	}
	oldFromZ, _ := dateEpochDay(old.From)
	oldToZ, _ := dateEpochDay(old.To)
	if fromZ > oldToZ+1 || toZ < oldFromZ-1 {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar %s: %d-%d leaves a gap to the stored %d-%d",
			up.ID, up.From, up.To, old.From, old.To)
	}
	if old.TZ != up.TZ {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar %s: time zone %q differs from the stored %q",
			up.ID, up.TZ, old.TZ)
	}
	if old.Template != up.Template {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar %s: session template differs from the stored one", up.ID)
	}
	res.From, res.To = min(old.From, up.From), max(old.To, up.To)
	if old.Source != up.Source {
		res.Source = CalendarSourceTemplate
	}
	return res, nil
}

// BuildCalendar builds the calendar of a coverage record and its stored days.
func BuildCalendar(cov *CalendarCoverage, days []calendar.Day) (*calendar.Calendar, *errs.Error) {
	if cov == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar coverage is required")
	}
	cal, err := calendar.New(days, cov.TZ, &calendar.Options{From: cov.From, To: cov.To,
		HolidaysUnknown: cov.Source != CalendarSourceProvider})
	if err != nil {
		return nil, errs.New(core.ErrBadConfig, fmt.Errorf("calendar %s: %w", cov.ID, err))
	}
	return cal, nil
}

// LoadCalendar reads a stored calendar. Both results are nil when the calendar is not stored.
func LoadCalendar(ctx context.Context, store CalendarStore, id string) (*calendar.Calendar, *CalendarCoverage, *errs.Error) {
	cov, err := store.GetCalendarCoverage(ctx, id)
	if err != nil || cov == nil {
		return nil, nil, err
	}
	days, err := store.GetCalendarDays(ctx, id, cov.From, cov.To)
	if err != nil {
		return nil, nil, err
	}
	cal, err := BuildCalendar(cov, days)
	if err != nil {
		return nil, nil, err
	}
	return cal, cov, nil
}

type sessionJSON struct {
	Kind  string `json:"kind"`
	Start int64  `json:"start"`
	End   int64  `json:"end"`
}

// EncodeCalendarSessions is the stored form of the sessions of a day: a JSON array of {kind,start,end} with
// UTC milliseconds, the same spelling as banexg.TradingSession.
func EncodeCalendarSessions(sessions []calendar.Session) string {
	items := make([]sessionJSON, len(sessions))
	for i, s := range sessions {
		items[i] = sessionJSON{Kind: s.Kind, Start: s.Start, End: s.End}
	}
	data, _ := json.Marshal(items)
	return string(data)
}

// DecodeCalendarSessions parses EncodeCalendarSessions output.
func DecodeCalendarSessions(text string) ([]calendar.Session, error) {
	var items []sessionJSON
	if err := json.Unmarshal([]byte(text), &items); err != nil {
		return nil, err
	}
	res := make([]calendar.Session, len(items))
	for i, s := range items {
		res[i] = calendar.Session{Kind: s.Kind, Start: s.Start, End: s.End}
	}
	return res, nil
}

// WidenCalendar builds the calendar of a stored coverage widened in memory to the dates from..to with the
// session templates the calendar was stored with: the offline fallback when no venue can extend the stored
// days. The widened part skips weekends only, so the result reports HolidaysKnown() == false. ok is false when
// the coverage has no template or the template days do not fit the stored ones.
func WidenCalendar(cov *CalendarCoverage, days []calendar.Day, from, to int32) (*calendar.Calendar, bool) {
	if cov == nil || (from >= cov.From && to <= cov.To) {
		return nil, false
	}
	templates, ok := parseCalendarTemplate(cov.Template)
	if !ok {
		return nil, false
	}
	from, to = min(from, cov.From), max(to, cov.To)
	all := make([]calendar.Day, 0, len(days)+64)
	if from < cov.From {
		head, err := calendar.ExpandTemplates(calendar.TemplateSpec{Sessions: templates, TZ: cov.TZ, From: from, To: addDays(cov.From, -1)})
		if err != nil {
			return nil, false
		}
		all = append(all, head...)
	}
	all = append(all, days...)
	if to > cov.To {
		tail, err := calendar.ExpandTemplates(calendar.TemplateSpec{Sessions: templates, TZ: cov.TZ, From: addDays(cov.To, 1), To: to})
		if err != nil {
			return nil, false
		}
		all = append(all, tail...)
	}
	cal, err := calendar.New(all, cov.TZ, &calendar.Options{From: from, To: to, HolidaysUnknown: true})
	if err != nil {
		return nil, false
	}
	return cal, true
}

// CalendarYears widens the time range [startMS, endMS) to the dates of whole calendar years and Monday-based
// weeks in the zone tz: the range calendars are loaded for, so that week, month and multi-day buckets are
// answerable.
func CalendarYears(tz string, startMS, endMS int64) (from, to int32, err error) {
	loc, err := time.LoadLocation(tz)
	if err != nil {
		return 0, 0, err
	}
	r := wholeYears(dateOfMS(startMS, loc), dateOfMS(endMS-1, loc))
	return r.from, r.to, nil
}
