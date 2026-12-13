package calendarstore

func (q Store) calendarTables() (day, cov string) {
	b := q.Backend()
	return b.Table(CalendarDaySpec), b.Table(CalendarCovSpec)
}
