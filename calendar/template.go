package calendar

import (
	"fmt"
	"time"
)

// Template is a recurring session in local time, the fallback when no vendor calendar exists.
type Template struct {
	Kind string
	// Days are the weekdays the session starts on, bit i = time.Weekday(i). 0 means Monday to Friday for day
	// sessions and "every trading day" for night sessions.
	Days uint8
	// Start and End are minutes from local midnight of the start date; End exceeds 1440 when the session ends
	// on a later date.
	Start, End int
}

// TemplateSpec describes a calendar by recurring sessions.
type TemplateSpec struct {
	Sessions []Template
	TZ       string  // IANA time zone of the templates and of trading dates
	From, To int32   // YYYYMMDD, inclusive
	Holidays []int32 // YYYYMMDD dates without trading
	// EarlyClose maps a date to the local minute at which its day sessions stop; the day is marked HalfDay.
	EarlyClose map[int32]int
	// NightAcrossHoliday keeps a night session whose start date is a holiday or that is separated from its
	// trading day by a holiday. By default such a night session does not trade.
	NightAcrossHoliday bool
}

const weekdayMask = 0b0111110 // Monday..Friday

// ExpandTemplates expands a template spec into concrete trading days.
//
// A date is a trading day when it is not a holiday and a non-night template starts on its weekday. A night
// template (KindNight) starts in the evening of a trading day (or of a weekday in its Days mask) and is listed
// under the next trading day, so a Friday night session belongs to Monday. Session times are local wall-clock
// times, so UTC offsets follow daylight saving.
func ExpandTemplates(spec TemplateSpec) ([]Day, error) {
	loc, err := time.LoadLocation(spec.TZ)
	if err != nil {
		return nil, fmt.Errorf("calendar: time zone %q: %w", spec.TZ, err)
	}
	_, _, _, ok1 := splitDate(spec.From)
	_, _, _, ok2 := splitDate(spec.To)
	if !ok1 || !ok2 || spec.From > spec.To {
		return nil, fmt.Errorf("calendar: invalid date range %d-%d", spec.From, spec.To)
	}
	var dayMask uint8
	for _, t := range spec.Sessions {
		if _, ok := kindBits[t.Kind]; !ok {
			return nil, fmt.Errorf("calendar: unknown session kind %q", t.Kind)
		}
		if t.Start < 0 || t.End <= t.Start || t.Days > 0x7f {
			return nil, fmt.Errorf("calendar: invalid %s template", t.Kind)
		}
		if t.Kind != KindNight {
			if t.Days == 0 {
				dayMask |= weekdayMask
			}
			dayMask |= t.Days
		}
	}
	if dayMask == 0 {
		return nil, fmt.Errorf("calendar: no day session template")
	}
	holidays := make(map[int]bool, len(spec.Holidays))
	for _, h := range spec.Holidays {
		if _, _, _, ok := splitDate(h); !ok {
			return nil, fmt.Errorf("calendar: invalid holiday %d", h)
		}
		holidays[epochDayOf(h)] = true
	}
	trading := func(z int) bool {
		return !holidays[z] && dayMask&(1<<weekdayOf(z)) != 0
	}
	clock := func(z, minute int) int64 {
		y, m, d := civil(z)
		return time.Date(y, time.Month(m), d, 0, minute, 0, 0, loc).UnixMilli()
	}
	var days []Day
	for z, end := epochDayOf(spec.From), epochDayOf(spec.To); z <= end; z++ {
		if !trading(z) {
			continue
		}
		day := Day{Date: dateOfEpochDay(z)}
		// Night sessions of the evenings since the previous trading day, oldest first.
		prev := z - 1
		for ; prev > z-15 && !trading(prev); prev-- {
		}
		for p := prev; p < z; p++ {
			blocked := false
			for q := p; q < z; q++ {
				blocked = blocked || holidays[q]
			}
			if blocked && !spec.NightAcrossHoliday {
				continue
			}
			for _, t := range spec.Sessions {
				if t.Kind != KindNight {
					continue
				}
				if (t.Days == 0 && !trading(p)) || (t.Days != 0 && t.Days&(1<<weekdayOf(p)) == 0) {
					continue
				}
				day.Sessions = append(day.Sessions, Session{Kind: t.Kind, Start: clock(p, t.Start), End: clock(p, t.End)})
			}
		}
		early, half := spec.EarlyClose[day.Date]
		wd := uint8(1) << weekdayOf(z)
		for _, t := range spec.Sessions {
			if t.Kind == KindNight {
				continue
			}
			if (t.Days == 0 && weekdayMask&wd == 0) || (t.Days != 0 && t.Days&wd == 0) {
				continue
			}
			start, stop := t.Start, t.End
			if half {
				if start >= early {
					continue
				}
				stop = min(stop, early)
			}
			day.Sessions = append(day.Sessions, Session{Kind: t.Kind, Start: clock(z, start), End: clock(z, stop)})
		}
		day.HalfDay = half
		days = append(days, day)
	}
	if len(days) == 0 {
		return nil, fmt.Errorf("calendar: no trading day in %d-%d", spec.From, spec.To)
	}
	return days, nil
}

// NewFromTemplates expands spec and builds the calendar, covering spec.From to spec.To (opt.From and opt.To are
// ignored). A spec without holidays yields a calendar whose HolidaysKnown is false.
func NewFromTemplates(spec TemplateSpec, opt *Options) (*Calendar, error) {
	days, err := ExpandTemplates(spec)
	if err != nil {
		return nil, err
	}
	o := Options{}
	if opt != nil {
		o = *opt
	}
	o.From, o.To = spec.From, spec.To
	// Without a holiday list the expansion only knows weekdays.
	o.HolidaysUnknown = o.HolidaysUnknown || len(spec.Holidays) == 0
	return New(days, spec.TZ, &o)
}
