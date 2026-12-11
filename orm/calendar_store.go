package orm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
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
	_ exg.CalendarStore = (*Queries)(nil)
	_ exg.CalendarStore = (*CalendarStore)(nil)

	// calendarWriteLocks serializes the writers of one calendar of one storage inside this process, so a
	// writer never plans its diff from rows another local writer has inserted but QuestDB has not applied.
	calendarWriteLocks sync.Map // root + "\x00" + calendar id -> *sync.Mutex
)

// CalendarStore is the exg.CalendarStore of a Storage: every call uses its own pooled connection, so one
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

func (s *CalendarStore) GetCalendarCoverage(ctx context.Context, id string) (res *exg.CalendarCoverage, err *errs.Error) {
	err = s.with(ctx, func(q *Queries) *errs.Error {
		res, err = q.GetCalendarCoverage(ctx, id)
		return err
	})
	return res, err
}

func (s *CalendarStore) ListCalendarCoverage(ctx context.Context) (res []*exg.CalendarCoverage, err *errs.Error) {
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

func (s *CalendarStore) SaveCalendar(ctx context.Context, up *exg.CalendarUpdate) (res *exg.CalendarCoverage, err *errs.Error) {
	err = s.with(ctx, func(q *Queries) *errs.Error {
		res, err = q.SaveCalendar(ctx, up)
		return err
	})
	return res, err
}

// LoadCalendar reads a stored calendar and builds it with its stored coverage. Both results are nil when the
// calendar is not stored.
func (s *CalendarStore) LoadCalendar(ctx context.Context, id string) (*calendar.Calendar, *exg.CalendarCoverage, *errs.Error) {
	return exg.LoadCalendar(ctx, s, id)
}

// LoadCalendar reads a stored calendar and builds it with its stored coverage. Both results are nil when the
// calendar is not stored.
func (q *Queries) LoadCalendar(ctx context.Context, id string) (*calendar.Calendar, *exg.CalendarCoverage, *errs.Error) {
	return exg.LoadCalendar(ctx, q, id)
}

func (q *Queries) calendarTables() (day, cov string) {
	if q.isQuestDB() {
		return calendarDayTableQuest, calendarCovTableQuest
	}
	return calendarDayTablePg, calendarCovTablePg
}

// GetCalendarCoverage returns the coverage record of a calendar, nil when it is not stored.
func (q *Queries) GetCalendarCoverage(ctx context.Context, id string) (*exg.CalendarCoverage, *errs.Error) {
	items, err := q.queryCalendarCoverage(ctx, id)
	if err != nil || len(items) == 0 {
		return nil, err
	}
	return items[0], nil
}

// ListCalendarCoverage returns the coverage records of every stored calendar, ascending by id.
func (q *Queries) ListCalendarCoverage(ctx context.Context) ([]*exg.CalendarCoverage, *errs.Error) {
	return q.queryCalendarCoverage(ctx, "")
}

func (q *Queries) queryCalendarCoverage(ctx context.Context, id string) ([]*exg.CalendarCoverage, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var sqlText string
	var args []any
	if q.isQuestDB() {
		unlock := q.LockCompactTableRead(calendarCovTableQuest)
		defer unlock()
		inner := "SELECT * FROM " + calendarCovTableQuest + " LATEST BY calendar_id"
		outer := " WHERE coalesce(is_deleted, false) = false"
		if id != "" {
			inner += " WHERE calendar_id = $1"
			outer += " AND calendar_id = $1"
			args = append(args, id)
		}
		sqlText = "SELECT calendar_id, tz, from_day, to_day, source, template, updated_ms FROM (" + inner + ")" +
			outer + " ORDER BY calendar_id"
	} else {
		sqlText = "SELECT calendar_id, tz, from_day, to_day, source, template, updated_ms FROM " + calendarCovTablePg
		if id != "" {
			sqlText += " WHERE calendar_id = $1"
			args = append(args, id)
		}
		sqlText += " ORDER BY calendar_id"
	}
	rows, err := q.db.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	var res []*exg.CalendarCoverage
	for rows.Next() {
		var c exg.CalendarCoverage
		var tz, source, template *string
		if err := rows.Scan(&c.ID, &tz, &c.From, &c.To, &source, &template, &c.UpdatedMS); err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err)
		}
		c.TZ, c.Source, c.Template = strOrEmpty(tz), strOrEmpty(source), strOrEmpty(template)
		res = append(res, &c)
	}
	if err := rows.Err(); err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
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
	if ctx == nil {
		ctx = context.Background()
	}
	var sqlText string
	if q.isQuestDB() {
		unlock := q.LockCompactTableRead(calendarDayTableQuest)
		defer unlock()
		sqlText = `SELECT trading_day, sessions, half_day
FROM (SELECT * FROM ` + calendarDayTableQuest + `
  LATEST BY calendar_id, trading_day WHERE calendar_id = $1)
WHERE calendar_id = $1 AND coalesce(is_deleted, false) = false AND trading_day >= $2 AND trading_day <= $3
ORDER BY trading_day`
	} else {
		sqlText = `SELECT trading_day, sessions, half_day FROM ` + calendarDayTablePg + `
WHERE calendar_id = $1 AND trading_day >= $2 AND trading_day <= $3 ORDER BY trading_day`
	}
	rows, err := q.db.Query(ctx, sqlText, id, from, to)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	var res []calendar.Day
	for rows.Next() {
		var day calendar.Day
		var sessions *string
		var half *bool
		if err := rows.Scan(&day.Date, &sessions, &half); err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err)
		}
		list, err := exg.DecodeCalendarSessions(strOrEmpty(sessions))
		if err != nil {
			return nil, errs.New(core.ErrDbReadFail, fmt.Errorf("calendar %s day %d: invalid sessions: %w", id, day.Date, err))
		}
		day.Sessions, day.HalfDay = list, half != nil && *half
		res = append(res, day)
	}
	if err := rows.Err(); err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	return res, nil
}

type calendarDayRow struct {
	date     int32
	sessions string
	half     bool
	deleted  bool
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
func (q *Queries) SaveCalendar(ctx context.Context, up *exg.CalendarUpdate) (*exg.CalendarCoverage, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if up == nil {
		return nil, errs.NewMsg(core.ErrBadConfig, "calendar update is required")
	}
	for i, day := range up.Days {
		if day.Date < up.From || day.Date > up.To || (i > 0 && day.Date <= up.Days[i-1].Date) {
			return nil, errs.NewMsg(core.ErrBadConfig, "calendar %s: day %d is out of order or outside %d-%d",
				up.ID, day.Date, up.From, up.To)
		}
	}
	questDB := q.isQuestDB()
	dayTable, covTable := q.calendarTables()

	lock, _ := calendarWriteLocks.LoadOrStore(q.processLockRoot()+"\x00"+up.ID, &sync.Mutex{})
	lock.(*sync.Mutex).Lock()
	defer lock.(*sync.Mutex).Unlock()

	if questDB {
		unlockDay := q.LockCompactTableRead(dayTable)
		defer unlockDay()
		unlockCov := q.LockCompactTableRead(covTable)
		defer unlockCov()
		for _, table := range []string{dayTable, covTable} {
			if err := waitForQuestCalendarWalApplied(ctx, q, table, up.ID); err != nil {
				return nil, NewDbErr(core.ErrDbReadFail, err)
			}
		}
	}

	old, err := q.GetCalendarCoverage(ctx, up.ID)
	if err != nil {
		return nil, err
	}
	cov, err := exg.MergeCalendarCoverage(old, up)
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
		writes = append(writes, calendarDayRow{date: day.Date, sessions: exg.EncodeCalendarSessions(day.Sessions), half: day.HalfDay})
	}
	for date := range oldByDate {
		writes = append(writes, calendarDayRow{date: date, sessions: "[]", deleted: true})
		removed++
	}
	slices.SortFunc(merged, func(a, b calendar.Day) int { return int(a.Date) - int(b.Date) })
	slices.SortFunc(writes, func(a, b calendarDayRow) int { return int(a.date) - int(b.date) })
	if _, err := exg.BuildCalendar(cov, merged); err != nil {
		return nil, err
	}
	covChanged := old == nil || old.TZ != cov.TZ || old.From != cov.From || old.To != cov.To ||
		old.Source != cov.Source || old.Template != cov.Template
	if len(writes) == 0 && !covChanged {
		return old, nil
	}
	cov.UpdatedMS = time.Now().UnixMilli()

	if !questDB {
		if err := q.saveCalendarPg(ctx, cov, writes); err != nil {
			return nil, NewDbErr(core.ErrDbExecFail, err)
		}
		return cov, nil
	}
	if len(writes) > 0 {
		last, err := q.insertCalendarDaysQuest(ctx, up.ID, writes)
		if err != nil {
			return nil, NewDbErr(core.ErrDbExecFail, err)
		}
		if err := waitForQuestCalendarVersionVisible(ctx, q, dayTable, up.ID, last); err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err)
		}
		q.MarkTableForCompact(dayTable, removed)
	}
	version, err2 := q.reserveMetadataVersions(ctx, covTable, 1, time.Time{})
	if err2 != nil {
		return nil, NewDbErr(core.ErrDbExecFail, err2)
	}
	if _, err := q.db.Exec(ctx, "INSERT INTO "+covTable+
		" (ts,calendar_id,tz,from_day,to_day,source,template,updated_ms,is_deleted) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,false)",
		version, cov.ID, cov.TZ, cov.From, cov.To, cov.Source, cov.Template, cov.UpdatedMS); err != nil {
		return nil, NewDbErr(core.ErrDbExecFail, err)
	}
	if err := waitForQuestCalendarVersionVisible(ctx, q, covTable, up.ID, version); err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	if old != nil {
		q.MarkTableForCompact(covTable, 1)
	}
	return cov, nil
}

// calendarDayContent is the comparable content of a stored day.
func calendarDayContent(day calendar.Day) string {
	if day.HalfDay {
		return "h" + exg.EncodeCalendarSessions(day.Sessions)
	}
	return exg.EncodeCalendarSessions(day.Sessions)
}

func (q *Queries) insertCalendarDaysQuest(ctx context.Context, id string, rows []calendarDayRow) (time.Time, error) {
	first, err := q.reserveMetadataVersions(ctx, calendarDayTableQuest, len(rows), time.Time{})
	if err != nil {
		return time.Time{}, err
	}
	// Booleans are written as literals, like the other metadata tables do.
	var last time.Time
	for off := 0; off < len(rows); off += calendarDayBatch {
		batch := rows[off:min(off+calendarDayBatch, len(rows))]
		var values strings.Builder
		args := make([]any, 0, len(batch)*4)
		for i, row := range batch {
			last = first.Add(time.Duration(off+i) * time.Microsecond)
			if i > 0 {
				values.WriteByte(',')
			}
			p := i*4 + 1
			fmt.Fprintf(&values, "($%d,$%d,$%d,$%d,%s,%s)", p, p+1, p+2, p+3, boolLit(row.half), boolLit(row.deleted))
			args = append(args, last, id, row.date, row.sessions)
		}
		sqlText := "INSERT INTO " + calendarDayTableQuest +
			" (ts,calendar_id,trading_day,sessions,half_day,is_deleted) VALUES " + values.String()
		if _, err := q.db.Exec(ctx, sqlText, args...); err != nil {
			return time.Time{}, err
		}
	}
	return last, nil
}

func (q *Queries) saveCalendarPg(ctx context.Context, cov *exg.CalendarCoverage, rows []calendarDayRow) error {
	var gone []int32
	for _, row := range rows {
		if row.deleted {
			gone = append(gone, row.date)
			continue
		}
		if _, err := q.db.Exec(ctx, `INSERT INTO `+calendarDayTablePg+` (calendar_id, trading_day, sessions, half_day)
VALUES ($1, $2, $3, $4)
ON CONFLICT (calendar_id, trading_day) DO UPDATE SET sessions = EXCLUDED.sessions, half_day = EXCLUDED.half_day`,
			cov.ID, row.date, row.sessions, row.half); err != nil {
			return err
		}
	}
	if len(gone) > 0 {
		if _, err := q.db.Exec(ctx, `DELETE FROM `+calendarDayTablePg+` WHERE calendar_id = $1 AND trading_day = ANY($2)`,
			cov.ID, gone); err != nil {
			return err
		}
	}
	_, err := q.db.Exec(ctx, `INSERT INTO `+calendarCovTablePg+` (calendar_id, tz, from_day, to_day, source, template, updated_ms)
VALUES ($1, $2, $3, $4, $5, $6, $7)
ON CONFLICT (calendar_id) DO UPDATE SET tz = EXCLUDED.tz, from_day = EXCLUDED.from_day, to_day = EXCLUDED.to_day,
  source = EXCLUDED.source, template = EXCLUDED.template, updated_ms = EXCLUDED.updated_ms`,
		cov.ID, cov.TZ, cov.From, cov.To, cov.Source, cov.Template, cov.UpdatedMS)
	return err
}

// waitForQuestCalendarWalApplied waits until every committed WAL transaction of a calendar table is applied, so
// the following read plans the diff from all rows written before it. A suspended table or a timeout is an error:
// the caller must not plan from a possibly stale read.
func waitForQuestCalendarWalApplied(ctx context.Context, q *Queries, table, id string) error {
	ok, err := questWaitForCondition(ctx, questReadAfterWriteTimeout, questReadAfterWritePollInterval, func() (bool, error) {
		_, applied, suspended, err := queryCompactWalFallback(ctx, q.db, table)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, fmt.Errorf("questdb table %s is not a WAL table or does not exist", table)
			}
			return false, err
		}
		if suspended {
			return false, fmt.Errorf("questdb WAL is suspended: table=%s", table)
		}
		return applied, nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return errs.NewMsg(core.ErrDbReadFail, "questdb WAL not applied before timeout: table=%s calendar=%s", table, id)
	}
	return nil
}

// waitForQuestCalendarVersionVisible waits until the version written last for a calendar can be read back.
func waitForQuestCalendarVersionVisible(ctx context.Context, q *Queries, table, id string, want time.Time) error {
	return waitForQuestTimestampVisible(ctx, q, "SELECT max(ts) FROM "+table+" WHERE calendar_id = $1", []any{id}, want,
		func() error {
			return errs.NewMsg(core.ErrDbReadFail, "questdb row version not visible before timeout: table=%s calendar=%s", table, id)
		})
}
