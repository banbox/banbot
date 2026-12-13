package orm

import (
	"context"
	"fmt"
	"slices"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banexg/errs"
)

// Calendar tables. QuestDB keeps append-only versions (read with LATEST BY, removed days are tombstones);
// TimescaleDB keeps one mutable row per key.
const (
	calendarDayTableQuest = "calendar_day_q"
	calendarCovTableQuest = "calendar_cov_q"
	calendarDayTablePg    = "calendar_day"
	calendarCovTablePg    = "calendar_cov"

	// calendarDayBatch bounds one INSERT: 4 bound parameters per row, far below the 65535 protocol limit.
	calendarDayBatch = 1000
)

var (
	_ calendarsync.CalendarStore = (*Queries)(nil)
	_ calendarsync.CalendarStore = (*CalendarStore)(nil)
)

// CalendarStore is the calendarsync.CalendarStore of a Storage: every call uses its own pooled connection, so one
// store can be shared by goroutines.
type CalendarStore struct {
	storage *Storage
}

// NewCalendarStore returns the calendar store of a storage.
func NewCalendarStore(storage *Storage) *CalendarStore {
	return &CalendarStore{storage: storage}
}

func (s *CalendarStore) with(ctx context.Context, fn func(q *Queries) *errs.Error) *errs.Error {
	if s == nil {
		return errs.NewMsg(core.ErrDbConnFail, "calendar store is not configured")
	}
	q, conn, err := s.storage.Conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	return fn(q)
}

func (s *CalendarStore) GetCalendarCoverage(ctx context.Context, id string) (res *calendarsync.CalendarCoverage, err *errs.Error) {
	err = s.with(ctx, func(q *Queries) *errs.Error {
		res, err = q.GetCalendarCoverage(ctx, id)
		return err
	})
	return res, err
}

func (s *CalendarStore) ListCalendarCoverage(ctx context.Context) (res []*calendarsync.CalendarCoverage, err *errs.Error) {
	err = s.with(ctx, func(q *Queries) *errs.Error {
		res, err = q.ListCalendarCoverage(ctx)
		return err
	})
	return res, err
}

func (s *CalendarStore) GetCalendarDays(ctx context.Context, id string, from, to int32) (res []calendar.Day, err *errs.Error) {
	err = s.with(ctx, func(q *Queries) *errs.Error {
		res, err = q.GetCalendarDays(ctx, id, from, to)
		return err
	})
	return res, err
}

func (s *CalendarStore) SaveCalendar(ctx context.Context, up *calendarsync.CalendarUpdate) (res *calendarsync.CalendarCoverage, err *errs.Error) {
	err = s.with(ctx, func(q *Queries) *errs.Error {
		res, err = q.SaveCalendar(ctx, up)
		return err
	})
	return res, err
}

// LoadCalendar reads a stored calendar and builds it with its stored coverage. Both results are nil when the
// calendar is not stored.
func (s *CalendarStore) LoadCalendar(ctx context.Context, id string) (*calendar.Calendar, *calendarsync.CalendarCoverage, *errs.Error) {
	return calendarsync.LoadCalendar(ctx, s, id)
}

// LoadCalendar reads a stored calendar and builds it with its stored coverage. Both results are nil when the
// calendar is not stored.
func (q *Queries) LoadCalendar(ctx context.Context, id string) (*calendar.Calendar, *calendarsync.CalendarCoverage, *errs.Error) {
	return calendarsync.LoadCalendar(ctx, q, id)
}

func (q *Queries) calendarTables() (day, cov string) {
	b := q.backend()
	return b.Table(calendarDaySpec), b.Table(calendarCovSpec)
}

// calendarDaySpec and calendarCovSpec declare the calendar tables: one row version per (calendar, trading day)
// and one coverage record per calendar.
var (
	calendarDaySpec = &TableSpec{
		Quest: calendarDayTableQuest, Pg: calendarDayTablePg, PgPKName: "calendar_day_pkey", PgOpenOnNewLine: true,
		Cols: []ColSpec{
			{Name: "calendar_id", Type: ColSymbol, Key: true, PgType: "varchar(64)"},
			{Name: "trading_day", Type: ColInt32, Key: true},
			{Name: "sessions", Type: ColString, NoDefault: true},
			{Name: "half_day", Type: ColBool},
		},
	}
	calendarCovSpec = &TableSpec{
		Quest: calendarCovTableQuest, Pg: calendarCovTablePg, PgInlinePK: true, PgOpenOnNewLine: true,
		Cols: []ColSpec{
			{Name: "calendar_id", Type: ColSymbol, Key: true, PgType: "varchar(64)"},
			{Name: "tz", Type: ColSymbol, PgType: "varchar(64)", NoDefault: true},
			{Name: "from_day", Type: ColInt32, NoDefault: true},
			{Name: "to_day", Type: ColInt32, NoDefault: true},
			{Name: "source", Type: ColSymbol, PgType: "varchar(16)", NoDefault: true},
			{Name: "template", Type: ColString},
			{Name: "updated_ms", Type: ColInt64},
		},
	}
)

type calendarDayRow struct {
	calendar string
	date     int32
	sessions string
	half     bool
	deleted  bool
}

type calendarCovRow struct {
	calendarsync.CalendarCoverage
	deleted bool
}

// calendarDayTable and calendarCovTable are the versioned tables of the calendar day lists and their coverage
// records, scoped by calendar. Their removed days leave garbage the compact worker collects.
var (
	calendarDayTable = NewVersionedTable(VersionedSpec[int32, calendarDayRow]{
		Table:  calendarDaySpec,
		Scope:  "calendar_id",
		Select: []string{"trading_day", "sessions", "half_day"},
		Key:    func(r *calendarDayRow) int32 { return r.date },
		Args:   func(r *calendarDayRow) []any { return []any{r.calendar, r.date, r.sessions, r.half} },
		Scan: func(scan func(dest ...any) error, r *calendarDayRow) error {
			var sessions *string
			var half *bool
			if err := scan(&r.date, &sessions, &half); err != nil {
				return err
			}
			r.sessions, r.half = strOrEmpty(sessions), half != nil && *half
			return nil
		},
		Deleted:    func(r *calendarDayRow) bool { return r.deleted },
		SetDeleted: func(r *calendarDayRow, v bool) { r.deleted = v },
		Less:       func(a, b *calendarDayRow) int { return int(a.date) - int(b.date) },
		Compacted:  true,
	})
	calendarCovTable = NewVersionedTable(VersionedSpec[string, calendarCovRow]{
		Table:  calendarCovSpec,
		Scope:  "calendar_id",
		Select: []string{"calendar_id", "tz", "from_day", "to_day", "source", "template", "updated_ms"},
		Key:    func(r *calendarCovRow) string { return r.ID },
		Args: func(r *calendarCovRow) []any {
			return []any{r.ID, r.TZ, r.From, r.To, r.Source, r.Template, r.UpdatedMS}
		},
		Scan: func(scan func(dest ...any) error, r *calendarCovRow) error {
			var tz, source, template *string
			if err := scan(&r.ID, &tz, &r.From, &r.To, &source, &template, &r.UpdatedMS); err != nil {
				return err
			}
			r.TZ, r.Source, r.Template = strOrEmpty(tz), strOrEmpty(source), strOrEmpty(template)
			return nil
		},
		Deleted:    func(r *calendarCovRow) bool { return r.deleted },
		SetDeleted: func(r *calendarCovRow, v bool) { r.deleted = v },
		Compacted:  true,
	})
)

// GetCalendarCoverage returns the coverage record of a calendar, nil when it is not stored.
func (q *Queries) GetCalendarCoverage(ctx context.Context, id string) (*calendarsync.CalendarCoverage, *errs.Error) {
	items, err := q.queryCalendarCoverage(ctx, id)
	if err != nil || len(items) == 0 {
		return nil, err
	}
	return items[0], nil
}

// ListCalendarCoverage returns the coverage records of every stored calendar, ascending by id.
func (q *Queries) ListCalendarCoverage(ctx context.Context) ([]*calendarsync.CalendarCoverage, *errs.Error) {
	return q.queryCalendarCoverage(ctx, "")
}

func (q *Queries) queryCalendarCoverage(ctx context.Context, id string) ([]*calendarsync.CalendarCoverage, *errs.Error) {
	var f CurrentFilter
	if id != "" {
		f.Keys = append(f.Keys, Eq("calendar_id", id))
	}
	rows, err := calendarCovTable.Current(ctx, q, f, " ORDER BY calendar_id")
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	res := make([]*calendarsync.CalendarCoverage, 0, len(rows))
	for i := range rows {
		res = append(res, &rows[i].CalendarCoverage)
	}
	return res, nil
}

func strOrEmpty(v *string) string {
	if v == nil {
		return ""
	}
	return *v
}

// GetCalendarDays returns the stored trading days of a calendar with from <= Date <= to, ascending. It does not
// look at the coverage record: use LoadCalendar to get a calendar that knows which dates it is complete for.
func (q *Queries) GetCalendarDays(ctx context.Context, id string, from, to int32) ([]calendar.Day, *errs.Error) {
	rows, err := calendarDayTable.Current(ctx, q, CurrentFilter{
		Keys:  []CondFn{Eq("calendar_id", id)},
		Facts: []CondFn{Cmp("trading_day", ">=", from), Cmp("trading_day", "<=", to)},
	}, " ORDER BY trading_day")
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	res := make([]calendar.Day, 0, len(rows))
	for i := range rows {
		list, err := calendarsync.DecodeCalendarSessions(rows[i].sessions)
		if err != nil {
			return nil, errs.New(core.ErrDbReadFail, fmt.Errorf("calendar %s day %d: invalid sessions: %w", id, rows[i].date, err))
		}
		res = append(res, calendar.Day{Date: rows[i].date, Sessions: list, HalfDay: rows[i].half})
	}
	return res, nil
}

// SaveCalendar stores up.Days as the complete day list of up.From..up.To and extends the coverage record.
//
// It is idempotent: only days whose content changed are written, stored days of the range that are no longer
// listed are removed, and an update that changes nothing writes nothing. The merged day list must build a valid
// calendar, so everything that is stored can be loaded.
//
// On QuestDB the write is ordered so that the coverage record never promises days a reader cannot see: the diff
// is planned only after earlier WAL transactions of both tables are applied, the day versions are inserted and
// awaited, and only then is the coverage version inserted and awaited. A visibility timeout returns a retryable
// core.ErrDbReadFail and leaves the old coverage in place, so the next call plans the same update again.
func (q *Queries) SaveCalendar(ctx context.Context, up *calendarsync.CalendarUpdate) (*calendarsync.CalendarCoverage, *errs.Error) {
	if up == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar update is required")
	}
	for i, day := range up.Days {
		if day.Date < up.From || day.Date > up.To || (i > 0 && day.Date <= up.Days[i-1].Date) {
			return nil, errs.NewMsg(core.ErrBadConfig, "calendar %s: day %d is out of order or outside %d-%d",
				up.ID, day.Date, up.From, up.To)
		}
	}
	// One writer per calendar of this storage: a writer never plans its diff from rows another local writer has
	// inserted but QuestDB has not applied.
	defer calendarDayTable.Guard(q, up.ID)()
	b := q.backend()
	for _, spec := range []*TableSpec{calendarDaySpec, calendarCovSpec} {
		release, err := b.BeginWrite(ctx, q, spec, "calendar="+up.ID)
		if err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err)
		}
		defer release()
	}

	old, err := q.GetCalendarCoverage(ctx, up.ID)
	if err != nil {
		return nil, err
	}
	cov, err := calendarsync.MergeCalendarCoverage(old, up)
	if err != nil {
		return nil, err
	}
	// Stored days are read over the whole resulting range, also outside the old coverage: an interrupted
	// earlier write may have left days there, and they must be diffed rather than trusted.
	stored, err := q.GetCalendarDays(ctx, up.ID, cov.From, cov.To)
	if err != nil {
		return nil, err
	}
	merged := make([]calendar.Day, 0, len(stored)+len(up.Days))
	var writes []calendarDayRow
	removed := 0
	oldByDate := make(map[int32]string, len(stored))
	for _, day := range stored {
		if day.Date < up.From || day.Date > up.To {
			merged = append(merged, day)
			continue
		}
		oldByDate[day.Date] = calendarDayContent(day)
	}
	for _, day := range up.Days {
		merged = append(merged, day)
		content := calendarDayContent(day)
		if prev, ok := oldByDate[day.Date]; ok {
			delete(oldByDate, day.Date)
			if prev == content {
				continue
			}
			removed++
		}
		writes = append(writes, calendarDayRow{calendar: up.ID, date: day.Date, sessions: calendarsync.EncodeCalendarSessions(day.Sessions), half: day.HalfDay})
	}
	for date := range oldByDate {
		writes = append(writes, calendarDayRow{calendar: up.ID, date: date, sessions: "[]", deleted: true})
		removed++
	}
	slices.SortFunc(merged, func(a, b calendar.Day) int { return int(a.Date) - int(b.Date) })
	slices.SortFunc(writes, func(a, b calendarDayRow) int { return int(a.date) - int(b.date) })
	if _, err := calendarsync.BuildCalendar(cov, merged); err != nil {
		return nil, err
	}
	covChanged := old == nil || old.TZ != cov.TZ || old.From != cov.From || old.To != cov.To ||
		old.Source != cov.Source || old.Template != cov.Template
	if len(writes) == 0 && !covChanged {
		return old, nil
	}
	cov.UpdatedMS = time.Now().UnixMilli()

	// The coverage record is written after the day versions can be read back, so it never promises days a
	// reader cannot see; a visibility timeout leaves the old coverage in place and the next call plans the same
	// update again.
	if _, err := calendarDayTable.WriteVersions(ctx, q, up.ID, writes); err != nil {
		return nil, err
	}
	if len(writes) > 0 {
		calendarDayTable.MarkCompact(q, removed)
	}
	if _, err := calendarCovTable.WriteVersions(ctx, q, up.ID, []calendarCovRow{{CalendarCoverage: *cov}}); err != nil {
		return nil, err
	}
	if old != nil {
		calendarCovTable.MarkCompact(q, 1)
	}
	return cov, nil
}

// calendarDayContent is the comparable content of a stored day.
func calendarDayContent(day calendar.Day) string {
	if day.HalfDay {
		return "h" + calendarsync.EncodeCalendarSessions(day.Sessions)
	}
	return calendarsync.EncodeCalendarSessions(day.Sessions)
}
