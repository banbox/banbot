package catalog

import (
	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/calendarstore"
)

// Calendars returns the calendar service of the catalog's runtime. It reads stored calendars through the
// catalog's storage once that is bound. It takes no catalog lock.
func (s *Catalog) Calendars() *orm.Calendars {
	if s == nil {
		return nil
	}
	if c := s.calendars.Load(); c != nil {
		return c
	}
	c := orm.NewCalendars(nil)
	c.StoreFn = func() calendarsync.CalendarStore {
		if storage := s.Storage(); storage != nil {
			return calendarstore.NewCalendarStore(storage)
		}
		return nil
	}
	s.calendars.CompareAndSwap(nil, c)
	return s.calendars.Load()
}

// Calendar returns the calendar of an instrument, calendar.FullDay for a nil catalog, a nil instrument and
// instruments that trade around the clock. It works for instruments that were not published by this catalog.
func (s *Catalog) Calendar(ins *orm.Instrument) *calendar.Calendar {
	if ins == nil || orm.Is24x7ID(ins.CalendarID) {
		return calendar.FullDay
	}
	if s == nil {
		return ins.Calendar()
	}
	return s.Calendars().Of(ins)
}

// CalendarBySID returns the calendar of the instrument with this sid: a slice index and a pointer load.
func (s *Catalog) CalendarBySID(sid int32) *calendar.Calendar {
	return s.BySID(sid).Calendar()
}

// CalendarRef returns the stable calendar handle of an instrument (nil = always open).
func (s *Catalog) CalendarRef(ins *orm.Instrument) *orm.CalRef {
	if s == nil || ins == nil || orm.Is24x7ID(ins.CalendarID) {
		return nil
	}
	return s.Calendars().Ref(ins)
}

// calendarOf is the calendar of an instrument for a query owner: the instrument's own handle, else the
// catalog the query is bound to.
func (q Store) CalendarOf(ins *orm.Instrument) *calendar.Calendar {
	if ins == nil || orm.Is24x7ID(ins.CalendarID) {
		return calendar.FullDay
	}
	if ins.CalHandle() != nil || q.CatalogState() == nil {
		return ins.Calendar()
	}
	return q.CatalogState().Calendar(ins)
}
