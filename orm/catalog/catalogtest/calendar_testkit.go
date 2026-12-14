package catalogtest

import (
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
)

// testBindCalendar registers cal as id in the catalog and returns the published instrument bound to it.
func TestBindCalendar(catalog *catalog.Catalog, ins *orm.Instrument, id string, cal *calendar.Calendar) *orm.Instrument {
	catalog.Calendars().Set(id, cal)
	ins.CalendarID = id
	catalog.Cache(ins)
	return catalog.BySID(ins.ID)
}
