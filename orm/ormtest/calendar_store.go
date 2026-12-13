package ormtest

import (
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/exg/calendarsync"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banexg/errs"
)

type CalendarFakeDay struct {
	Ts       time.Time
	Id       string
	Date     int32
	Sessions string
	Half     bool
	Deleted  bool
}

type CalendarFakeCov struct {
	Ts                       time.Time
	Id, Tz, Source, Template string
	From, To                 int32
	Updated                  int64
}

// calendarTestDay is a 09:30-11:30 + 13:00-15:00 Shanghai day.
func CalendarTestDay(date int32) calendar.Day {
	loc, _ := time.LoadLocation("Asia/Shanghai")
	at := func(h, m int) int64 {
		return time.Date(int(date/10000), time.Month(date/100%100), int(date%100), h, m, 0, 0, loc).UnixMilli()
	}
	return calendar.Day{Date: date, Sessions: []calendar.Session{
		{Kind: calendar.KindRegular, Start: at(9, 30), End: at(11, 30)},
		{Kind: calendar.KindRegular, Start: at(13, 0), End: at(15, 0)},
	}}
}

func CalendarTestUpdate(from, to int32, dates ...int32) *calendarsync.CalendarUpdate {
	up := &calendarsync.CalendarUpdate{ID: "XSHG", TZ: "Asia/Shanghai", Source: calendarsync.CalendarSourceProvider, From: from, To: to}
	for _, date := range dates {
		up.Days = append(up.Days, CalendarTestDay(date))
	}
	return up
}

func RequireCalendarErrCode(t *testing.T, err *errs.Error, code int, text string) {
	t.Helper()
	if err == nil || err.Code != code || !strings.Contains(err.Short(), text) {
		t.Fatalf("error = %v, want code %d containing %q", err, code, text)
	}
}
