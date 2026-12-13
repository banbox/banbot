package readmodel

import (
	"context"

	"github.com/banbox/banbot/orm/calendarstore"
)

// CalendarInfo is the coverage record of one stored trading calendar: the trading-day range it is complete for.
// A date inside the range without a stored day is a non-trading day.
type CalendarInfo struct {
	ID        string `json:"id"`
	TZ        string `json:"tz"`       // IANA zone the trading dates are expressed in
	FromDay   int32  `json:"from_day"` // YYYYMMDD, inclusive
	ToDay     int32  `json:"to_day"`   // YYYYMMDD, inclusive
	Source    string `json:"source"`   // provider or template
	UpdatedMs int64  `json:"updated_ms"`
}

// SessionSpan is one continuous trading interval, [start_ms, end_ms) in UTC milliseconds.
type SessionSpan struct {
	Kind    string `json:"kind"` // pre open_auc regular close_auc post night
	StartMs int64  `json:"start_ms"`
	EndMs   int64  `json:"end_ms"`
}

// CalendarDay is one trading day with its sessions.
type CalendarDay struct {
	Date     int32         `json:"date"` // YYYYMMDD in the calendar's zone
	HalfDay  bool          `json:"half_day"`
	Sessions []SessionSpan `json:"sessions"`
}

// ListCalendars returns the coverage record of every stored calendar, ordered by id.
func (r *Reader) ListCalendars(ctx context.Context) ([]CalendarInfo, error) {
	rows, err := calendarstore.On(r.q).ListCalendarCoverage(ctx)
	if err != nil {
		return nil, err
	}
	out := make([]CalendarInfo, 0, len(rows))
	for _, row := range rows {
		out = append(out, newCalendarInfo(row.ID, row.TZ, row.From, row.To, row.Source, row.UpdatedMS))
	}
	return out, nil
}

// GetCalendar returns the coverage record of calendar id, nil when it is not stored.
func (r *Reader) GetCalendar(ctx context.Context, id string) (*CalendarInfo, error) {
	row, err := calendarstore.On(r.q).GetCalendarCoverage(ctx, id)
	if err != nil {
		return nil, err
	}
	if row == nil {
		return nil, nil
	}
	info := newCalendarInfo(row.ID, row.TZ, row.From, row.To, row.Source, row.UpdatedMS)
	return &info, nil
}

func newCalendarInfo(id, tz string, from, to int32, source string, updated int64) CalendarInfo {
	return CalendarInfo{ID: id, TZ: tz, FromDay: from, ToDay: to, Source: source, UpdatedMs: updated}
}

// CalendarDays returns the stored trading days of calendar id with from <= date <= to (YYYYMMDD), ascending.
func (r *Reader) CalendarDays(ctx context.Context, id string, from, to int32) ([]CalendarDay, error) {
	if id == "" {
		return nil, argError("calendar id is required")
	}
	days, err := calendarstore.On(r.q).GetCalendarDays(ctx, id, from, to)
	if err != nil {
		return nil, err
	}
	out := make([]CalendarDay, 0, len(days))
	for _, day := range days {
		item := CalendarDay{Date: day.Date, HalfDay: day.HalfDay, Sessions: make([]SessionSpan, 0, len(day.Sessions))}
		for _, s := range day.Sessions {
			item.Sessions = append(item.Sessions, SessionSpan{Kind: s.Kind, StartMs: s.Start, EndMs: s.End})
		}
		out = append(out, item)
	}
	return out, nil
}
