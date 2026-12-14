package catalog_test

import (
	"testing"

	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
)

// The bar grid of a query comes from the calendar of the instrument in the catalog the query is bound to, not
// from the session list of the exchange adapter: a night session moves the end of a daily bar, never its label.
func TestExplicitQueryGridUsesCatalogCalendar(t *testing.T) {
	const dayMS = int64(24 * 60 * 60 * 1000)
	cal := ormtest.TestTemplateCalendar(t, calendar.TemplateSpec{
		TZ: "Asia/Shanghai", From: 20240304, To: 20240315,
		Sessions: []calendar.Template{
			{Kind: calendar.KindNight, Start: 21 * 60, End: 23 * 60},
			{Kind: calendar.KindRegular, Start: 9 * 60, End: 15 * 60},
		},
	}, true)
	state := catalog.NewCatalogForVenue("legacy")
	bound := catalogtest.TestBindCalendar(state, &orm.Instrument{ID: 7, Scope: "legacy", Kind: orm.KindFuture, Symbol: "RUNTIME2405", Base: "RUNTIME", Quote: "CNY"}, "TEST.NIGHT", cal)
	q := catalog.On(storage.NewWithStorage(nil, storage.NewStorage(nil, true, "storage:alignment"))).WithSeriesCatalog(state)

	// A literal that no catalog published resolves through the catalog of the query.
	literal := &orm.Instrument{ID: 7, Scope: "legacy", Kind: orm.KindFuture, Symbol: "RUNTIME2405", CalendarID: "TEST.NIGHT"}
	for _, exs := range []*orm.Instrument{bound, literal} {
		got := catalog.On(q).CalendarOf(exs)
		if got != cal {
			t.Fatalf("calendarOf = %p, want the catalog calendar %p", got, cal)
		}
		// Monday night 21:30 belongs to Tuesday: the daily label is Tuesday local midnight and the bar ends at
		// Tuesday 15:00.
		label := got.Bind(dayMS).Align(ormtest.TestCalMS(t, "Asia/Shanghai", "2024-03-11 21:30"))
		if want := ormtest.TestCalMS(t, "Asia/Shanghai", "2024-03-12 00:00"); label != want {
			t.Fatalf("daily label = %d, want %d", label, want)
		}
		if end, want := got.Bind(dayMS).BarEnd(label), ormtest.TestCalMS(t, "Asia/Shanghai", "2024-03-12 15:00"); end != want {
			t.Fatalf("daily end = %d, want %d", end, want)
		}
	}
	plain := &orm.Instrument{ID: 8, Scope: "legacy", Kind: orm.KindSpot, Symbol: "RUNTIME/USDT"}
	if got := catalog.On(q).CalendarOf(plain); got != calendar.FullDay {
		t.Fatalf("round-the-clock instrument calendar = %p, want FullDay", got)
	}
	if got := catalog.On(q).CalendarOf(plain).Bind(dayMS).Align(1_700_000_000_000); got != 1_700_000_000_000/dayMS*dayMS {
		t.Fatalf("round-the-clock daily label = %d", got)
	}
}
