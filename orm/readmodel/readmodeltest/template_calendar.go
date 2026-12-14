package readmodeltest

import (
	"context"
	"testing"

	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm/calendarstore"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

// SeedTemplateCalendar stores a run-unique template-source calendar for 2026-01-05..2026-01-09 (Asia/Shanghai):
// a regular session 09:30-11:30 and 13:00-15:00 Monday to Friday, so one 90-minute break each day. It returns
// the calendar id.
func SeedTemplateCalendar(ctx context.Context, t *testing.T, st *storage.Storage) string {
	t.Helper()
	id := "tpl" + ormtest.RealDBRunID()
	tz := "Asia/Shanghai"
	sessions := []calendar.Template{{Kind: calendar.KindRegular, Start: 570, End: 690}, {Kind: calendar.KindRegular, Start: 780, End: 900}}
	days, err := calendar.ExpandTemplates(calendar.TemplateSpec{Sessions: sessions, TZ: tz, From: 20260105, To: 20260109})
	if err != nil {
		t.Fatal(err)
	}
	if _, serr := calendarstore.NewCalendarStore(st).SaveCalendar(ctx, &calendarsync.CalendarUpdate{
		ID: id, TZ: tz, Source: calendarsync.CalendarSourceTemplate, Template: calendarsync.CalendarTemplateJSON(tz, sessions),
		From: 20260105, To: 20260109, Days: days,
	}); serr != nil {
		t.Fatalf("SaveCalendar: %v", serr)
	}
	return id
}
