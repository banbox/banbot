package orm

import (
	"context"
	"errors"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg/calendarsync"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

type calendarFakeDay struct {
	ts       time.Time
	id       string
	date     int32
	sessions string
	half     bool
	deleted  bool
}

type calendarFakeCov struct {
	ts                       time.Time
	id, tz, source, template string
	from, to                 int32
	updated                  int64
}

// calendarFakeDB emulates the two calendar tables of either backend. On QuestDB inserted versions stay
// invisible until the max(ts) probe of their table has been asked applyAfter times (never when applyAfter < 0),
// which is how a WAL table behaves between commit and apply.
type calendarFakeDB struct {
	quest bool

	days, pendingDays []calendarFakeDay
	covs, pendingCovs []calendarFakeCov

	applyAfter           int
	dayProbes, covProbes int
	walLag               map[string]int // table -> polls that still report unapplied transactions
	walSuspended         map[string]bool
	walProbes            map[string]int

	log []string // "exec <table>", "query <table>" in call order
}

func newCalendarFakeDB(quest bool) *calendarFakeDB {
	return &calendarFakeDB{quest: quest, walLag: map[string]int{}, walSuspended: map[string]bool{}, walProbes: map[string]int{}}
}

func calendarSQLTable(sql string) string {
	for _, table := range []string{calendarDayTableQuest, calendarCovTableQuest, calendarDayTablePg, calendarCovTablePg} {
		if strings.Contains(sql, " "+table+" ") || strings.Contains(sql, " "+table+"\n") || strings.HasSuffix(sql, " "+table) {
			return table
		}
	}
	return ""
}

func (db *calendarFakeDB) Exec(_ context.Context, sql string, args ...interface{}) (pgconn.CommandTag, error) {
	table := calendarSQLTable(sql)
	db.log = append(db.log, "exec "+table)
	switch {
	case strings.HasPrefix(sql, "INSERT INTO "+calendarDayTableQuest):
		// Rows are "($n,$n,$n,$n,<half>,<deleted>)" with the booleans as literals.
		rows := strings.Split(sql[strings.Index(sql, "VALUES ")+len("VALUES "):], "),(")
		if len(rows)*4 != len(args) {
			return pgconn.CommandTag{}, errors.New("day insert: rows and arguments do not match")
		}
		for i, row := range rows {
			lits := strings.Split(strings.Trim(row, "()"), ",")
			if len(lits) != 6 {
				return pgconn.CommandTag{}, errors.New("day insert: unexpected row " + row)
			}
			db.pendingDays = append(db.pendingDays, calendarFakeDay{ts: args[i*4].(time.Time), id: args[i*4+1].(string),
				date: args[i*4+2].(int32), sessions: args[i*4+3].(string), half: lits[4] == "true", deleted: lits[5] == "true"})
		}
	case strings.HasPrefix(sql, "INSERT INTO "+calendarCovTableQuest):
		db.pendingCovs = append(db.pendingCovs, calendarFakeCov{ts: args[0].(time.Time), id: args[1].(string),
			tz: args[2].(string), from: args[3].(int32), to: args[4].(int32), source: args[5].(string),
			template: args[6].(string), updated: args[7].(int64)})
	case strings.HasPrefix(sql, "INSERT INTO "+calendarDayTablePg):
		db.days = append(db.days, calendarFakeDay{ts: time.UnixMicro(int64(len(db.days) + 1)), id: args[0].(string),
			date: args[1].(int32), sessions: args[2].(string), half: args[3].(bool)})
	case strings.HasPrefix(sql, "DELETE FROM "+calendarDayTablePg):
		db.days = append(db.days, calendarFakeDay{ts: time.UnixMicro(int64(len(db.days) + 1)), id: args[0].(string),
			date: args[1].(int32), deleted: true})
	case strings.HasPrefix(sql, "INSERT INTO "+calendarCovTablePg):
		db.covs = append(db.covs, calendarFakeCov{ts: time.UnixMicro(int64(len(db.covs) + 1)), id: args[0].(string),
			tz: args[1].(string), from: args[2].(int32), to: args[3].(int32), source: args[4].(string),
			template: args[5].(string), updated: args[6].(int64)})
	default:
		return pgconn.CommandTag{}, errors.New("unexpected Exec: " + sql)
	}
	return pgconn.CommandTag{}, nil
}

func (db *calendarFakeDB) Query(_ context.Context, sql string, args ...interface{}) (pgx.Rows, error) {
	table := calendarSQLTable(sql)
	db.log = append(db.log, "query "+table)
	if db.quest != strings.Contains(sql, "LATEST BY") {
		return nil, errors.New("query does not match the backend: " + sql)
	}
	switch table {
	case calendarDayTableQuest, calendarDayTablePg:
		id, from, to := args[0].(string), args[1].(int32), args[2].(int32)
		latest := map[int32]calendarFakeDay{}
		for _, row := range db.days {
			if row.id == id && !row.ts.Before(latest[row.date].ts) {
				latest[row.date] = row
			}
		}
		var rows [][]any
		for date, row := range latest {
			if !row.deleted && date >= from && date <= to {
				sessions, half := row.sessions, row.half
				rows = append(rows, []any{date, &sessions, &half})
			}
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i][0].(int32) < rows[j][0].(int32) })
		return newInterfaceRows(rows), nil
	case calendarCovTableQuest, calendarCovTablePg:
		latest := map[string]calendarFakeCov{}
		for _, row := range db.covs {
			if (len(args) == 0 || row.id == args[0].(string)) && !row.ts.Before(latest[row.id].ts) {
				latest[row.id] = row
			}
		}
		var rows [][]any
		for _, row := range latest {
			tz, source, template := row.tz, row.source, row.template
			rows = append(rows, []any{row.id, &tz, row.from, row.to, &source, &template, row.updated})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i][0].(string) < rows[j][0].(string) })
		return newInterfaceRows(rows), nil
	}
	return nil, errors.New("unexpected Query: " + sql)
}

func (db *calendarFakeDB) QueryRow(_ context.Context, sql string, args ...interface{}) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT sequencerTxn, writerTxn, suspended"):
		table := args[0].(string)
		db.walProbes[table]++
		writer := int64(7)
		if db.walLag[table] != 0 {
			if db.walLag[table] > 0 {
				db.walLag[table]--
			}
			writer = 6
		}
		return scriptedRow{values: []any{int64(7), writer, db.walSuspended[table]}}
	case strings.HasPrefix(sql, "SELECT coalesce(cast(max(ts) as long), 0) FROM"):
		return scriptedRow{values: []any{int64(0)}}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+calendarDayTableQuest):
		db.dayProbes++
		if db.applyAfter >= 0 && db.dayProbes > db.applyAfter {
			db.days, db.pendingDays = append(db.days, db.pendingDays...), nil
		}
		var maxTS *time.Time
		for _, row := range db.days {
			if row.id == args[0].(string) && (maxTS == nil || row.ts.After(*maxTS)) {
				ts := row.ts
				maxTS = &ts
			}
		}
		return visibilityRowStub{scan: func(dest ...interface{}) error { *dest[0].(**time.Time) = maxTS; return nil }}
	case strings.HasPrefix(sql, "SELECT max(ts) FROM "+calendarCovTableQuest):
		db.covProbes++
		if db.applyAfter >= 0 && db.covProbes > db.applyAfter {
			db.covs, db.pendingCovs = append(db.covs, db.pendingCovs...), nil
		}
		var maxTS *time.Time
		for _, row := range db.covs {
			if row.id == args[0].(string) && (maxTS == nil || row.ts.After(*maxTS)) {
				ts := row.ts
				maxTS = &ts
			}
		}
		return visibilityRowStub{scan: func(dest ...interface{}) error { *dest[0].(**time.Time) = maxTS; return nil }}
	}
	return scriptedRow{err: errors.New("unexpected QueryRow: " + sql)}
}

func (db *calendarFakeDB) CopyFrom(context.Context, pgx.Identifier, []string, pgx.CopyFromSource) (int64, error) {
	panic("unexpected CopyFrom call")
}

func (db *calendarFakeDB) execs(table string) int {
	n := 0
	for _, entry := range db.log {
		if entry == "exec "+table {
			n++
		}
	}
	return n
}

func newCalendarTestQueries(t *testing.T, quest bool, waitChecks int) (*Queries, *calendarFakeDB) {
	t.Helper()
	db := newCalendarFakeDB(quest)
	return testQueries(t, db, quest, withScriptedPoll(waitChecks)), db
}

// calendarTestDay is a 09:30-11:30 + 13:00-15:00 Shanghai day.
func calendarTestDay(date int32) calendar.Day {
	loc, _ := time.LoadLocation("Asia/Shanghai")
	at := func(h, m int) int64 {
		return time.Date(int(date/10000), time.Month(date/100%100), int(date%100), h, m, 0, 0, loc).UnixMilli()
	}
	return calendar.Day{Date: date, Sessions: []calendar.Session{
		{Kind: calendar.KindRegular, Start: at(9, 30), End: at(11, 30)},
		{Kind: calendar.KindRegular, Start: at(13, 0), End: at(15, 0)},
	}}
}

func calendarTestUpdate(from, to int32, dates ...int32) *calendarsync.CalendarUpdate {
	up := &calendarsync.CalendarUpdate{ID: "XSHG", TZ: "Asia/Shanghai", Source: calendarsync.CalendarSourceProvider, From: from, To: to}
	for _, date := range dates {
		up.Days = append(up.Days, calendarTestDay(date))
	}
	return up
}

func requireCalendarErrCode(t *testing.T, err *errs.Error, code int, text string) {
	t.Helper()
	if err == nil || err.Code != code || !strings.Contains(err.Short(), text) {
		t.Fatalf("error = %v, want code %d containing %q", err, code, text)
	}
}

func TestSaveCalendarQuestMakesDaysVisibleBeforeCoverageAndRoundTrips(t *testing.T) {
	q, db := newCalendarTestQueries(t, true, 5)
	db.applyAfter = 2 // the first two probes of each table still miss the inserted versions
	ctx := context.Background()

	cov, err := q.SaveCalendar(ctx, calendarTestUpdate(20240101, 20240107, 20240102, 20240103, 20240104, 20240105))
	if err != nil {
		t.Fatal(err)
	}
	if cov.From != 20240101 || cov.To != 20240107 || cov.Source != calendarsync.CalendarSourceProvider || cov.UpdatedMS == 0 {
		t.Fatalf("coverage = %+v", cov)
	}
	if db.dayProbes != 3 || db.covProbes != 3 {
		t.Fatalf("visibility was not polled until the versions applied: day=%d cov=%d", db.dayProbes, db.covProbes)
	}
	// The coverage insert must come after the day insert and after the day visibility polls.
	dayExec, covExec := -1, -1
	for i, entry := range db.log {
		switch entry {
		case "exec " + calendarDayTableQuest:
			dayExec = i
		case "exec " + calendarCovTableQuest:
			covExec = i
		}
	}
	if dayExec < 0 || covExec < dayExec {
		t.Fatalf("write order = %v", db.log)
	}
	if len(db.pendingDays) != 0 || len(db.pendingCovs) != 0 || len(db.days) != 4 || len(db.covs) != 1 {
		t.Fatalf("applied rows: days=%d cov=%d pending=%d/%d", len(db.days), len(db.covs), len(db.pendingDays), len(db.pendingCovs))
	}
	for i := 1; i < len(db.days); i++ {
		if !db.days[i].ts.After(db.days[i-1].ts) {
			t.Fatalf("day versions are not strictly increasing: %v then %v", db.days[i-1].ts, db.days[i].ts)
		}
	}

	cal, loaded, err := q.LoadCalendar(ctx, "XSHG")
	if err != nil {
		t.Fatal(err)
	}
	if loaded.From != 20240101 || loaded.To != 20240107 || cal.Zone() != "Asia/Shanghai" {
		t.Fatalf("loaded coverage = %+v zone=%s", loaded, cal.Zone())
	}
	want := calendarTestDay(20240103)
	if day, ok := cal.Day(20240103); !ok || len(day.Sessions) != 2 || day.Sessions[1] != want.Sessions[1] {
		t.Fatalf("loaded day = %+v", day)
	}
	// 2024-01-01 and the weekend are inside the coverage without a stored day: known to be closed.
	monday := want.Sessions[0].Start - 2*86400000
	if !cal.Covers(monday) || cal.IsOpen(monday) {
		t.Fatal("a covered date without a stored day must be a known non-trading day")
	}
	// The week 2024-01-01..07 is fully covered, so its weekly bucket is answerable.
	if _, _, ok := cal.Bind(7 * 86400_000).Bucket(want.Sessions[0].Start); !ok {
		t.Fatal("weekly bucket of a fully covered week is not answerable: stored coverage was not applied")
	}

	missing, none, err := q.LoadCalendar(ctx, "XNYS")
	if err != nil || missing != nil || none != nil {
		t.Fatalf("unknown calendar = %v %v %v", missing, none, err)
	}
	list, err := q.ListCalendarCoverage(ctx)
	if err != nil || len(list) != 1 || list[0].ID != "XSHG" {
		t.Fatalf("list = %+v err=%v", list, err)
	}
}

func TestSaveCalendarQuestDayVisibilityTimeoutDoesNotAdvanceCoverage(t *testing.T) {
	q, db := newCalendarTestQueries(t, true, 3)
	db.applyAfter = -1 // the WAL never applies inside the wait
	ctx := context.Background()

	_, err := q.SaveCalendar(ctx, calendarTestUpdate(20240102, 20240105, 20240102, 20240103, 20240104, 20240105))
	requireCalendarErrCode(t, err, core.ErrDbReadFail, "table=calendar_day_q calendar_id=XSHG")
	if db.dayProbes != 3 {
		t.Fatalf("day visibility polls = %d, want the whole wait budget of 3", db.dayProbes)
	}
	if db.execs(calendarCovTableQuest) != 0 || len(db.pendingCovs) != 0 {
		t.Fatalf("coverage was written although its days are not visible: %v", db.log)
	}
	if cov, err := q.GetCalendarCoverage(ctx, "XSHG"); err != nil || cov != nil {
		t.Fatalf("coverage after timeout = %+v err=%v", cov, err)
	}

	// The WAL applies later. The retry plans from the now visible rows: nothing is rewritten, only the
	// coverage that the first attempt had to withhold is recorded.
	db.days, db.pendingDays = append(db.days, db.pendingDays...), nil
	db.applyAfter, db.log = 0, nil
	cov, err := q.SaveCalendar(ctx, calendarTestUpdate(20240102, 20240105, 20240102, 20240103, 20240104, 20240105))
	if err != nil {
		t.Fatal(err)
	}
	if db.execs(calendarDayTableQuest) != 0 || db.execs(calendarCovTableQuest) != 1 || cov.To != 20240105 {
		t.Fatalf("retry after timeout: log=%v cov=%+v", db.log, cov)
	}
}

func TestSaveCalendarQuestCoverageVisibilityTimeoutIsRetryable(t *testing.T) {
	q, db := newCalendarTestQueries(t, true, 2)
	ctx := context.Background()
	if _, err := q.SaveCalendar(ctx, calendarTestUpdate(20240102, 20240103, 20240102, 20240103)); err != nil {
		t.Fatal(err)
	}
	// Extending: the day versions apply at once, the coverage version does not apply inside the wait.
	db.applyAfter, db.covProbes = 1000, 0
	db.dayProbes = 1000
	_, err := q.SaveCalendar(ctx, calendarTestUpdate(20240104, 20240105, 20240104, 20240105))
	requireCalendarErrCode(t, err, core.ErrDbReadFail, "table=calendar_cov_q calendar_id=XSHG")
	cov, err := q.GetCalendarCoverage(ctx, "XSHG")
	if err != nil || cov == nil || cov.To != 20240103 {
		t.Fatalf("visible coverage after timeout = %+v err=%v, want the old range", cov, err)
	}
}

func TestSaveCalendarQuestWaitsForAppliedWalBeforePlanning(t *testing.T) {
	t.Run("polls", func(t *testing.T) {
		q, db := newCalendarTestQueries(t, true, 4)
		db.walLag[calendarDayTableQuest] = 2
		if _, err := q.SaveCalendar(context.Background(), calendarTestUpdate(20240102, 20240102, 20240102)); err != nil {
			t.Fatal(err)
		}
		if db.walProbes[calendarDayTableQuest] < 3 {
			t.Fatalf("WAL probes = %d, want polling until applied", db.walProbes[calendarDayTableQuest])
		}
		firstQuery := -1
		for i, entry := range db.log {
			if strings.HasPrefix(entry, "query ") {
				firstQuery = i
				break
			}
		}
		if firstQuery != 0 || db.walProbes[calendarCovTableQuest] == 0 {
			t.Fatalf("stored state was read before both WAL checks: log=%v probes=%v", db.log, db.walProbes)
		}
	})
	t.Run("timeout", func(t *testing.T) {
		q, db := newCalendarTestQueries(t, true, 3)
		db.walLag[calendarCovTableQuest] = -1
		_, err := q.SaveCalendar(context.Background(), calendarTestUpdate(20240102, 20240102, 20240102))
		requireCalendarErrCode(t, err, core.ErrDbReadFail, "WAL not applied before timeout: table=calendar_cov_q")
		if len(db.log) != 0 {
			t.Fatalf("a stale read or a write happened after the WAL wait timed out: %v", db.log)
		}
	})
	t.Run("suspended", func(t *testing.T) {
		q, db := newCalendarTestQueries(t, true, 3)
		db.walSuspended[calendarDayTableQuest] = true
		_, err := q.SaveCalendar(context.Background(), calendarTestUpdate(20240102, 20240102, 20240102))
		requireCalendarErrCode(t, err, core.ErrDbReadFail, "WAL is suspended: table=calendar_day_q")
		if len(db.log) != 0 {
			t.Fatalf("suspended WAL did not stop the write: %v", db.log)
		}
	})
}

func TestSaveCalendarIsIdempotentAndTombstonesRemovedDays(t *testing.T) {
	for _, quest := range []bool{true, false} {
		q, db := newCalendarTestQueries(t, quest, 2)
		ctx := context.Background()
		dayTable, covTable := q.calendarTables()
		first := calendarTestUpdate(20240101, 20240105, 20240102, 20240103, 20240104, 20240105)
		if _, err := q.SaveCalendar(ctx, first); err != nil {
			t.Fatal(err)
		}
		db.log = nil
		same, err := q.SaveCalendar(ctx, first)
		if err != nil || same == nil || same.To != 20240105 {
			t.Fatalf("quest=%v repeat = %+v err=%v", quest, same, err)
		}
		if db.execs(dayTable)+db.execs(covTable) != 0 {
			t.Fatalf("quest=%v: repeating an update wrote rows: %v", quest, db.log)
		}

		// A corrected update: 01-03 turns out to be a holiday, 01-04 becomes a half day.
		fixed := calendarTestUpdate(20240101, 20240105, 20240102, 20240104, 20240105)
		fixed.Days[1].HalfDay = true
		fixed.Days[1].Sessions = fixed.Days[1].Sessions[:1]
		db.log = nil
		if _, err := q.SaveCalendar(ctx, fixed); err != nil {
			t.Fatal(err)
		}
		if quest {
			added := db.days[len(db.days)-2:]
			if !added[0].deleted || added[0].date != 20240103 || added[1].date != 20240104 || !added[1].half || added[1].deleted {
				t.Fatalf("versions written for the correction = %+v", added)
			}
			if db.execs(covTable) != 1 {
				t.Fatalf("a content change must refresh the coverage record: %v", db.log)
			}
		}
		days, err := q.GetCalendarDays(ctx, "XSHG", 20240101, 20240105)
		if err != nil || len(days) != 3 || days[1].Date != 20240104 || !days[1].HalfDay || len(days[1].Sessions) != 1 {
			t.Fatalf("quest=%v days after correction = %+v err=%v", quest, days, err)
		}
	}
}

func TestSaveCalendarExtendsCoverageAndRejectsGapsAndUnloadableDays(t *testing.T) {
	q, _ := newCalendarTestQueries(t, true, 2)
	ctx := context.Background()
	if _, err := q.SaveCalendar(ctx, calendarTestUpdate(20240108, 20240112, 20240108, 20240109, 20240110, 20240111, 20240112)); err != nil {
		t.Fatal(err)
	}
	_, err := q.SaveCalendar(ctx, calendarTestUpdate(20240102, 20240105, 20240102))
	requireCalendarErrCode(t, err, core.ErrBadConfig, "leaves a gap")

	// 2024-01-06/07 is the adjacent weekend: touching ranges merge.
	cov, err := q.SaveCalendar(ctx, calendarTestUpdate(20240102, 20240107, 20240102, 20240103, 20240104, 20240105))
	if err != nil || cov.From != 20240102 || cov.To != 20240112 {
		t.Fatalf("extended coverage = %+v err=%v", cov, err)
	}
	// Extending with template days downgrades the source: holidays are unknown for a part of the range.
	tpl := calendarTestUpdate(20240113, 20240116, 20240115, 20240116)
	tpl.Source = calendarsync.CalendarSourceTemplate
	cov, err = q.SaveCalendar(ctx, tpl)
	if err != nil || cov.Source != calendarsync.CalendarSourceTemplate || cov.To != 20240116 {
		t.Fatalf("mixed-source coverage = %+v err=%v", cov, err)
	}
	// Refetching the whole range from a provider upgrades it again.
	all := calendarTestUpdate(20240102, 20240116, 20240102, 20240103, 20240104, 20240105, 20240108, 20240109, 20240110,
		20240111, 20240112, 20240115, 20240116)
	cov, err = q.SaveCalendar(ctx, all)
	if err != nil || cov.Source != calendarsync.CalendarSourceProvider {
		t.Fatalf("upgraded coverage = %+v err=%v", cov, err)
	}

	// A day that overlaps a stored neighbour could never be loaded again: it is rejected before any write.
	bad := calendarTestUpdate(20240117, 20240117, 20240117)
	bad.Days[0].Sessions[0].Start = calendarTestDay(20240116).Sessions[1].Start
	_, err = q.SaveCalendar(ctx, bad)
	requireCalendarErrCode(t, err, core.ErrBadConfig, "overlaps")
	bad = calendarTestUpdate(20240117, 20240118, 20240118, 20240117)
	_, err = q.SaveCalendar(ctx, bad)
	requireCalendarErrCode(t, err, core.ErrBadConfig, "out of order")
	bad = calendarTestUpdate(20240117, 20240117, 20240117)
	bad.ID = calendar.FullDayID
	_, err = q.SaveCalendar(ctx, bad)
	requireCalendarErrCode(t, err, core.ErrBadConfig, "24x7")
}

func TestCalendarTablesAreRegisteredForBothBackends(t *testing.T) {
	for _, table := range []string{calendarDayTableQuest, calendarCovTableQuest} {
		meta, ok := compactTables[table]
		if !ok || !strings.Contains(strings.ToLower(ddlQdbMigrations), "create table if not exists "+table+" (") {
			t.Fatalf("%s is not registered for compaction and DDL", table)
		}
		if !strings.Contains(ddlQdbMigrations, "DEDUP UPSERT KEYS("+meta.DedupKeys+")") {
			t.Fatalf("%s: compaction dedup keys %q differ from the DDL", table, meta.DedupKeys)
		}
		found := false
		for _, name := range compactTableOrder {
			found = found || name == table
		}
		if !found {
			t.Fatalf("%s is missing from compactTableOrder", table)
		}
	}
	// A database that already ran every versioned step still gets the tables from the create-table pass.
	var created []string
	db := &rewriteExecStub{exec: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
		created = append(created, sql)
		return pgconn.CommandTag{}, nil
	}}
	if err := ensureQuestDBCreateTables(context.Background(), db, ddlQdbMigrations); err != nil {
		t.Fatal(err)
	}
	for _, stmt := range splitQuestDBStatements(ddlQdbMigrations) {
		upper := strings.ToUpper(stmt)
		if !strings.HasPrefix(upper, "CREATE TABLE ") && !strings.HasPrefix(upper, "ALTER TABLE ") && !strings.HasPrefix(upper, "INSERT INTO ") &&
			!strings.HasPrefix(upper, "DROP TABLE IF EXISTS ") && !strings.HasPrefix(upper, "TRUNCATE TABLE ") {
			t.Fatalf("migration text does not split into DDL/copy statements (a semicolon inside a comment?): %q", stmt)
		}
	}
	joined := strings.Join(created, "\n")
	for _, table := range []string{calendarDayTableQuest, calendarCovTableQuest} {
		if !strings.Contains(joined, "CREATE TABLE IF NOT EXISTS "+table+" (") {
			t.Fatalf("startup create-table pass does not create %s", table)
		}
	}
	pg := strings.ToLower(ddlPgMigrations)
	for _, want := range []string{"create table if not exists public.calendar_day", "create table if not exists public.calendar_cov",
		"primary key (calendar_id, trading_day)"} {
		if !strings.Contains(pg, want) {
			t.Fatalf("pg migrations miss %q", want)
		}
	}
}

// TestCalendarStoreIntegration runs the store against the configured database (QuestDB or TimescaleDB).
func TestCalendarStoreIntegration(t *testing.T) {
	testutil.RequireIntegration(t)
	var storage *Storage
	if os.Getenv(realDBPgEnv) != "" {
		storage, _ = realDBOpen(t, realDBPgEnv, "timescale")
	} else {
		storage, _ = realDBOpen(t, realDBQuestEnv, "questdb")
	}
	store := NewCalendarStore(storage)
	ctx := context.Background()
	id := "TEST" + time.Now().UTC().Format("150405.000000")
	first := calendarTestUpdate(20240101, 20240105, 20240102, 20240103, 20240104, 20240105)
	first.ID = id
	cov, err := store.SaveCalendar(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	again, err := store.SaveCalendar(ctx, first)
	if err != nil || again.UpdatedMS != cov.UpdatedMS {
		t.Fatalf("repeated save rewrote the calendar: %+v then %+v err=%v", cov, again, err)
	}
	fixed := calendarTestUpdate(20240101, 20240107, 20240102, 20240104, 20240105)
	fixed.ID = id
	if _, err := store.SaveCalendar(ctx, fixed); err != nil {
		t.Fatal(err)
	}
	cal, loaded, err := store.LoadCalendar(ctx, id)
	if err != nil || cal == nil || loaded.From != 20240101 || loaded.To != 20240107 {
		t.Fatalf("loaded = %+v err=%v", loaded, err)
	}
	if _, ok := cal.Day(20240103); ok {
		t.Fatal("removed day is still read")
	}
	if days := cal.Days(20240101, 20240107); len(days) != 3 {
		t.Fatalf("days = %+v", days)
	}
	list, err := store.ListCalendarCoverage(ctx)
	if err != nil || !slices.ContainsFunc(list, func(c *calendarsync.CalendarCoverage) bool { return c.ID == id }) {
		t.Fatalf("list misses %s: err=%v", id, err)
	}
}
