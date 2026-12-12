package orm

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// memQuestBarDB is an in-memory QuestDB double for the bar table migration (version 8). Tables hold per-sid row
// counts. WAL lag is modelled per table: while lag[table] > 0 every WAL probe reports pending transactions and
// every read of the table shows it empty (a reader ahead of the apply job), each probe consuming one step.
type memQuestBarDB struct {
	tables   map[string]map[int32]int64
	sranges  map[string]int64 // rows per tbl value
	lag      map[string]int
	dropLag  map[string]int // probes during which a dropped table is still listed
	dropped  map[string]bool
	versions []int64
	execs    []string
	execErr  func(sql string) error
}

func newMemQuestBarDB() *memQuestBarDB {
	return &memQuestBarDB{tables: map[string]map[int32]int64{}, sranges: map[string]int64{}, lag: map[string]int{},
		dropLag: map[string]int{}, dropped: map[string]bool{}}
}

func unquoteIdent(name string) string { return strings.Trim(name, `"`) }

func (db *memQuestBarDB) exists(table string) bool {
	if db.dropped[table] {
		if db.dropLag[table] > 0 {
			db.dropLag[table]--
			return true
		}
		delete(db.dropped, table)
	}
	_, ok := db.tables[table]
	return ok
}

func (db *memQuestBarDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	db.execs = append(db.execs, sql)
	if db.execErr != nil {
		if err := db.execErr(sql); err != nil {
			return pgconn.CommandTag{}, err
		}
	}
	switch {
	case strings.HasPrefix(sql, "RENAME TABLE "):
		parts := strings.Fields(sql)
		from, to := unquoteIdent(parts[2]), unquoteIdent(parts[4])
		rows, ok := db.tables[from]
		if !ok {
			return pgconn.CommandTag{}, fmt.Errorf("table does not exist [table=%s]", from)
		}
		if _, taken := db.tables[to]; taken {
			return pgconn.CommandTag{}, fmt.Errorf("table already exists [table=%s]", to)
		}
		delete(db.tables, from)
		db.tables[to] = rows
		db.lag[to] = db.lag[from]
		delete(db.lag, from)
	case strings.HasPrefix(sql, "DROP TABLE "):
		name := unquoteIdent(strings.Fields(sql)[len(strings.Fields(sql))-1])
		if len(db.tables[name]) > 0 {
			panic("migration dropped a table that holds rows: " + name)
		}
		delete(db.tables, name)
		db.dropped[name] = true
	case strings.HasPrefix(sql, "UPDATE sranges_q SET tbl"):
		target, source := args[0].(string), args[1].(string)
		if n := db.sranges[source]; n > 0 {
			db.sranges[target] += n
			delete(db.sranges, source)
		}
	case strings.HasPrefix(sql, "create table if not exists "):
		name, _, _ := strings.Cut(strings.TrimPrefix(sql, "create table if not exists "), " ")
		if _, ok := db.tables[name]; !ok {
			db.tables[name] = map[int32]int64{}
		}
	case strings.HasPrefix(sql, "insert into schema_migrations"):
		db.versions = append(db.versions, args[0].(int64))
	}
	return pgconn.CommandTag{}, nil
}

func (db *memQuestBarDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT count(*) FROM tables() WHERE table_name"):
		if db.exists(args[0].(string)) {
			return fakeRow{vals: []any{int64(1)}}
		}
		return fakeRow{vals: []any{int64(0)}}
	case strings.HasPrefix(sql, "SELECT table_row_count, wal_pending_row_count, wal_txn, table_txn, table_suspended"):
		table := args[0].(string)
		if _, ok := db.tables[table]; !ok && table != "sranges_q" {
			return fakeRow{err: pgx.ErrNoRows}
		}
		var total int64
		for _, n := range db.tables[table] {
			total += n
		}
		if db.lag[table] > 0 {
			db.lag[table]--
			return fakeRow{vals: []any{int64(0), total, int64(7), int64(6), false}}
		}
		return fakeRow{vals: []any{total, int64(0), int64(7), int64(7), false}}
	case strings.HasPrefix(sql, "SELECT count(*) FROM sranges_q WHERE tbl"):
		return fakeRow{vals: []any{db.sranges[args[0].(string)]}}
	}
	return fakeRow{err: fmt.Errorf("unexpected QueryRow: %s", sql)}
}

func (db *memQuestBarDB) Query(_ context.Context, sql string, _ ...any) (pgx.Rows, error) {
	if !strings.HasPrefix(sql, `SELECT "sid", count(*) FROM `) {
		return nil, fmt.Errorf("unexpected Query: %s", sql)
	}
	table := unquoteIdent(strings.Fields(sql)[4])
	rows, ok := db.tables[table]
	if !ok {
		return nil, fmt.Errorf("table does not exist [table=%s]", table)
	}
	if db.lag[table] > 0 { // rows not applied yet are invisible
		db.lag[table]--
		return newFakeRows(nil), nil
	}
	sids := make([]int32, 0, len(rows))
	for sid := range rows {
		sids = append(sids, sid)
	}
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	out := make([][]any, 0, len(sids))
	for _, sid := range sids {
		out = append(out, []any{sid, rows[sid]})
	}
	return newFakeRows(out), nil
}

func (db *memQuestBarDB) count(prefix string) int {
	n := 0
	for _, sql := range db.execs {
		if strings.HasPrefix(sql, prefix) {
			n++
		}
	}
	return n
}

// legacyQuestBarDB is a database of the single-family layout: kline tables with rows and coverage rows.
func legacyQuestBarDB() *memQuestBarDB {
	db := newMemQuestBarDB()
	for i, tf := range StoredKlineTimeframes() {
		db.tables["kline_"+tf] = map[int32]int64{1: int64(100 * (i + 1)), 2: 7}
		db.sranges["kline_"+tf] = int64(3 + i)
	}
	db.sranges["oi_1h"] = 5 // coverage of another series is not touched
	return db
}

func assertQuestBarMigrated(t *testing.T, db *memQuestBarDB) {
	t.Helper()
	for i, tf := range StoredKlineTimeframes() {
		if _, ok := db.tables["kline_"+tf]; ok {
			t.Fatalf("kline_%s still exists", tf)
		}
		got := db.tables["bar_crypto_"+tf]
		if got[1] != int64(100*(i+1)) || got[2] != 7 || len(got) != 2 {
			t.Fatalf("bar_crypto_%s rows = %v", tf, got)
		}
		if db.sranges["kline_"+tf] != 0 || db.sranges["bar_crypto_"+tf] != int64(3+i) {
			t.Fatalf("sranges of %s: %v", tf, db.sranges)
		}
	}
	if db.sranges["oi_1h"] != 5 {
		t.Fatalf("coverage of another series changed: %v", db.sranges)
	}
}

// barMigrationStorage is a QuestDB storage whose visibility waits check four times and never sleep.
func barMigrationStorage(t *testing.T) *Storage {
	t.Helper()
	return testStorage(t, true, withVisibilityPoll(adjPollScript(4)))
}

const questBarMigrationDDL = "-- version 8\n-- bar table families\n"

func TestQuestBarMigrationRenamesKlineTablesAndCoverage(t *testing.T) {
	storage := barMigrationStorage(t)
	db := legacyQuestBarDB()
	db.lag["kline_1m"] = 2 // the source WAL is still applying: the hook must wait before counting
	got, err := storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err != nil || got != 8 || !slices.Equal(db.versions, []int64{8}) {
		t.Fatalf("version=%d versions=%v err=%v", got, db.versions, err)
	}
	assertQuestBarMigrated(t, db)
	if db.count("DROP TABLE") != 0 {
		t.Fatalf("migration dropped a table: %v", db.execs)
	}
	// the ensure pass that follows creates the other families and leaves the migrated tables alone
	if err := ensureQuestBarTables(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	for _, table := range StoredBarTables() {
		if _, ok := db.tables[table]; !ok {
			t.Fatalf("%s missing after the ensure pass", table)
		}
	}
	assertQuestBarMigrated(t, db)
	// replaying an applied version is a no-op
	execs := len(db.execs)
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 8); err != nil || got != 8 || len(db.execs) != execs {
		t.Fatalf("applied version replayed: version=%d err=%v", got, err)
	}
}

func TestQuestBarMigrationFreshDatabaseHasNothingToRename(t *testing.T) {
	storage := barMigrationStorage(t)
	db := newMemQuestBarDB()
	got, err := storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err != nil || got != 8 || db.count("RENAME TABLE") != 0 || db.count("DROP TABLE") != 0 {
		t.Fatalf("fresh database: version=%d err=%v execs=%v", got, err, db.execs)
	}
}

func TestQuestBarMigrationRetriesAfterPartialFailure(t *testing.T) {
	storage := barMigrationStorage(t)
	db := legacyQuestBarDB()
	want := errors.New("rename interrupted")
	db.execErr = func(sql string) error {
		if strings.HasPrefix(sql, `RENAME TABLE "kline_15m"`) {
			return want
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if !errors.Is(err, want) || got != 7 || len(db.versions) != 0 {
		t.Fatalf("interrupted migration recorded: version=%d versions=%v err=%v", got, db.versions, err)
	}
	if _, ok := db.tables["bar_crypto_1m"]; !ok || db.tables["kline_15m"][1] != 300 || db.tables["kline_1d"][2] != 7 {
		t.Fatalf("partial state lost rows: %v", db.tables)
	}
	db.execErr = nil
	got, err = storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err != nil || got != 8 || !slices.Equal(db.versions, []int64{8}) {
		t.Fatalf("retry: version=%d versions=%v err=%v", got, db.versions, err)
	}
	assertQuestBarMigrated(t, db)
}

// The source WAL never catches up: nothing is renamed, the version stays unrecorded and a later start succeeds.
func TestQuestBarMigrationSourceWalTimeoutLeavesEverythingRetryable(t *testing.T) {
	storage := barMigrationStorage(t)
	db := legacyQuestBarDB()
	db.lag["kline_1m"] = 1000
	got, err := storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "WAL not fully applied") || got != 7 || len(db.versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.versions, err)
	}
	if db.count("RENAME TABLE") != 0 || db.count("DROP TABLE") != 0 || db.count("UPDATE sranges_q") != 0 {
		t.Fatalf("migration acted on an unapplied source: %v", db.execs)
	}
	if db.tables["kline_1m"][1] != 100 || db.sranges["kline_1m"] != 3 {
		t.Fatalf("source changed: %v %v", db.tables, db.sranges)
	}
	db.lag["kline_1m"] = 0
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7); err != nil || got != 8 {
		t.Fatalf("retry: version=%d err=%v", got, err)
	}
	assertQuestBarMigrated(t, db)
}

// The renamed table does not show the source's rows in time: the step fails without recording the version and
// without dropping anything. The retry finds the source gone and completes.
func TestQuestBarMigrationRenameVisibilityTimeout(t *testing.T) {
	storage := barMigrationStorage(t)
	db := legacyQuestBarDB()
	db.execErr = func(sql string) error {
		if strings.HasPrefix(sql, `RENAME TABLE "kline_1m"`) {
			db.lag["kline_1m"] = 1000 // carried over to the renamed table: its rows stay invisible
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "does not show the rows") || got != 7 || len(db.versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.versions, err)
	}
	if db.count("DROP TABLE") != 0 || db.count("UPDATE sranges_q") != 0 || db.tables["bar_crypto_1m"][1] != 100 || db.sranges["kline_1m"] != 3 {
		t.Fatalf("timeout cleared state: execs=%v tables=%v sranges=%v", db.execs, db.tables, db.sranges)
	}
	db.execErr = nil
	db.lag["bar_crypto_1m"] = 0
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7); err != nil || got != 8 {
		t.Fatalf("retry: version=%d err=%v", got, err)
	}
	assertQuestBarMigrated(t, db)
}

// A target that already holds rows is never dropped: the migration stops with both tables intact.
func TestQuestBarMigrationRefusesNonEmptyTarget(t *testing.T) {
	storage := barMigrationStorage(t)
	db := legacyQuestBarDB()
	db.tables["bar_crypto_5m"] = map[int32]int64{9: 1}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "bar_crypto_5m already exists and holds rows") || got != 7 || len(db.versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.versions, err)
	}
	if db.count("DROP TABLE") != 0 || db.tables["bar_crypto_5m"][9] != 1 || db.tables["kline_5m"][1] != 200 {
		t.Fatalf("data dropped or moved: execs=%v tables=%v", db.execs, db.tables)
	}
}

// An existing target that looks empty while its WAL is still applying is not dropped on that single read: the
// hook waits for the WAL, then sees the rows and refuses.
func TestQuestBarMigrationDoesNotTrustEmptyReadOfLaggingTarget(t *testing.T) {
	storage := barMigrationStorage(t)
	db := legacyQuestBarDB()
	db.tables["bar_crypto_1m"] = map[int32]int64{9: 4}
	db.lag["bar_crypto_1m"] = 2
	got, err := storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "already exists and holds rows") || got != 7 || db.count("DROP TABLE") != 0 {
		t.Fatalf("version=%d err=%v execs=%v", got, err, db.execs)
	}
	// and when the target WAL never applies, the hook times out instead of dropping
	db.lag["bar_crypto_1m"] = 1000
	got, err = storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "WAL not fully applied") || got != 7 || db.count("DROP TABLE") != 0 ||
		db.tables["bar_crypto_1m"][9] != 4 || db.tables["kline_1m"][1] != 100 {
		t.Fatalf("version=%d err=%v execs=%v tables=%v", got, err, db.execs, db.tables)
	}
}

// A verified-empty target (e.g. created by an earlier ensure pass) is dropped, the drop is awaited, then the
// source takes its name.
func TestQuestBarMigrationReplacesVerifiedEmptyTarget(t *testing.T) {
	storage := barMigrationStorage(t)
	db := legacyQuestBarDB()
	db.tables["bar_crypto_1h"] = map[int32]int64{}
	db.lag["bar_crypto_1h"] = 1
	db.dropLag["bar_crypto_1h"] = 2
	got, err := storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err != nil || got != 8 || db.count(`DROP TABLE "bar_crypto_1h"`) != 1 || db.count("DROP TABLE") != 1 {
		t.Fatalf("version=%d err=%v execs=%v", got, err, db.execs)
	}
	assertQuestBarMigrated(t, db)
	drop := slices.Index(db.execs, `DROP TABLE "bar_crypto_1h"`)
	if drop < 0 || !strings.HasPrefix(db.execs[drop+1], `RENAME TABLE "kline_1h" TO "bar_crypto_1h"`) {
		t.Fatalf("drop and rename order: %v", db.execs)
	}
}

// The coverage rewrite is an UPDATE applied through the WAL: until no row of the old name is visible the step
// is not done, a timeout leaves the version unrecorded, and the retry re-issues the idempotent UPDATE.
func TestQuestBarMigrationCoverageRewriteWaitsAndTimesOut(t *testing.T) {
	storage := barMigrationStorage(t)
	db := legacyQuestBarDB()
	visible := false
	stuck := &stuckSRangesDB{memQuestBarDB: db, stuck: func() bool { return !visible }}
	got, err := storage.applyQuestDBMigrations(context.Background(), stuck, questBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "sranges_q still shows 3 rows of kline_1m") || got != 7 || len(db.versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.versions, err)
	}
	if _, ok := db.tables["bar_crypto_1m"]; !ok || db.tables["kline_5m"][1] != 200 {
		t.Fatalf("tables after the timeout: %v", db.tables)
	}
	visible = true
	updates := db.count("UPDATE sranges_q")
	if got, err = storage.applyQuestDBMigrations(context.Background(), stuck, questBarMigrationDDL, 7); err != nil || got != 8 {
		t.Fatalf("retry: version=%d err=%v", got, err)
	}
	if db.count("UPDATE sranges_q") != updates+len(StoredKlineTimeframes()) {
		t.Fatalf("retry did not re-issue the coverage UPDATE: %v", db.execs)
	}
	assertQuestBarMigrated(t, db)
	// the coverage wait also requires the sranges_q WAL to be applied before it trusts a zero count
	db2 := legacyQuestBarDB()
	db2.lag["sranges_q"] = 2
	if got, err = storage.applyQuestDBMigrations(context.Background(), db2, questBarMigrationDDL, 7); err != nil || got != 8 || db2.lag["sranges_q"] != 0 {
		t.Fatalf("lagging sranges_q: version=%d err=%v lag=%d", got, err, db2.lag["sranges_q"])
	}
}

// stuckSRangesDB keeps the old coverage rows visible while stuck reports true (an UPDATE not applied yet).
type stuckSRangesDB struct {
	*memQuestBarDB
	stuck func() bool
}

func (db *stuckSRangesDB) Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	if strings.HasPrefix(sql, "UPDATE sranges_q SET tbl") && db.stuck() {
		db.execs = append(db.execs, sql)
		return pgconn.CommandTag{}, nil
	}
	return db.memQuestBarDB.Exec(ctx, sql, args...)
}

func TestQuestMigrationHookNeedsQueryableConnection(t *testing.T) {
	storage := barMigrationStorage(t)
	db := &rewriteExecStub{exec: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
		return pgconn.CommandTag{}, nil
	}}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, questBarMigrationDDL, 7)
	if err == nil || got != 7 {
		t.Fatalf("hook ran without a queryable connection: version=%d err=%v", got, err)
	}
}

// pgBarMigrationDB records the statements of the PostgreSQL hook and answers its catalog probes.
type pgBarMigrationDB struct {
	tables map[string]bool // table -> holds rows
	execs  []string
}

func (db *pgBarMigrationDB) Exec(_ context.Context, sql string, args ...any) (pgconn.CommandTag, error) {
	db.execs = append(db.execs, strings.TrimSpace(sql+" "+strings.Trim(fmt.Sprintf("%v", args), "[]")))
	fields := strings.Fields(sql)
	switch {
	case strings.HasPrefix(sql, "ALTER TABLE") && strings.Contains(sql, "RENAME TO"):
		from, to := unquoteIdent(strings.TrimPrefix(fields[2], "public.")), unquoteIdent(fields[5])
		db.tables[to] = db.tables[from]
		delete(db.tables, from)
	case strings.HasPrefix(sql, "DROP TABLE"):
		name := unquoteIdent(strings.TrimPrefix(fields[2], "public."))
		if db.tables[name] {
			panic("dropped a table that holds rows: " + name)
		}
		delete(db.tables, name)
	}
	return pgconn.CommandTag{}, nil
}

func (db *pgBarMigrationDB) Query(context.Context, string, ...any) (pgx.Rows, error) {
	return nil, errors.New("unexpected Query")
}

func (db *pgBarMigrationDB) QueryRow(_ context.Context, sql string, args ...any) pgx.Row {
	switch {
	case strings.HasPrefix(sql, "SELECT to_regclass"):
		_, ok := db.tables[unquoteIdent(strings.TrimPrefix(args[0].(string), "public."))]
		return fakeRow{vals: []any{ok}}
	case strings.HasPrefix(sql, "SELECT EXISTS (SELECT 1 FROM public."):
		name := unquoteIdent(strings.TrimSuffix(strings.TrimPrefix(sql, "SELECT EXISTS (SELECT 1 FROM public."), ")"))
		return fakeRow{vals: []any{db.tables[name]}}
	}
	return fakeRow{err: fmt.Errorf("unexpected QueryRow: %s", sql)}
}

func TestPgBarMigrationHookStatements(t *testing.T) {
	db := &pgBarMigrationDB{tables: map[string]bool{"kline_1m": true, "kline_1h": true, "bar_crypto_1h": false}}
	if err := migratePgKlineToBarTables(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	want := []string{
		`ALTER TABLE public."kline_1m" RENAME TO "bar_crypto_1m"`,
		`ALTER INDEX IF EXISTS public."kline_1m_sid_idx" RENAME TO "bar_crypto_1m_sid_idx"`,
		`ALTER INDEX IF EXISTS public."kline_1m_sid_time_pkey" RENAME TO "bar_crypto_1m_sid_time_pkey"`,
		`UPDATE public.sranges SET tbl = $1 WHERE tbl = $2 bar_crypto_1m kline_1m`,
		`UPDATE public.sranges SET tbl = $1 WHERE tbl = $2 bar_crypto_5m kline_5m`,
		`UPDATE public.sranges SET tbl = $1 WHERE tbl = $2 bar_crypto_15m kline_15m`,
		`DROP TABLE public."bar_crypto_1h"`,
		`ALTER TABLE public."kline_1h" RENAME TO "bar_crypto_1h"`,
		`ALTER INDEX IF EXISTS public."kline_1h_sid_idx" RENAME TO "bar_crypto_1h_sid_idx"`,
		`ALTER INDEX IF EXISTS public."kline_1h_sid_time_pkey" RENAME TO "bar_crypto_1h_sid_time_pkey"`,
		`UPDATE public.sranges SET tbl = $1 WHERE tbl = $2 bar_crypto_1h kline_1h`,
		`UPDATE public.sranges SET tbl = $1 WHERE tbl = $2 bar_crypto_1d kline_1d`,
	}
	if !slices.Equal(db.execs, want) {
		t.Fatalf("statements:\n%s\nwant:\n%s", strings.Join(db.execs, "\n"), strings.Join(want, "\n"))
	}
	if !db.tables["bar_crypto_1m"] || !db.tables["bar_crypto_1h"] || len(db.tables) != 2 {
		t.Fatalf("tables = %v", db.tables)
	}
	// a target that holds rows stops the migration before anything is dropped or renamed
	db = &pgBarMigrationDB{tables: map[string]bool{"kline_1m": true, "bar_crypto_1m": true}}
	if err := migratePgKlineToBarTables(context.Background(), db); err == nil || len(db.execs) != 0 {
		t.Fatalf("non-empty target: err=%v execs=%v", err, db.execs)
	}
	for version, want := range map[int]string{7: "continue when to_regclass", 8: "continue when to_regclass"} {
		if !strings.Contains(pgMigrationBody(version), want) {
			t.Fatalf("version %d must skip kline tables a fresh database never had", version)
		}
	}
	if pgMigrationHooks[13] == nil || questMigrationHooks[8] == nil || pgMigrationBody(13) == "" {
		t.Fatal("bar family migration is not registered")
	}
}

// A column added to a WAL table is not visible to the next statement until the WAL is applied: the runner
// waits after every ALTER, and a timeout leaves the version unrecorded.
func TestQuestMigrationWaitsForAlterToApply(t *testing.T) {
	storage := barMigrationStorage(t)
	const ddl = "-- version 20\nALTER TABLE probe_q ADD COLUMN extra INT;\nINSERT INTO probe_q (extra) VALUES (1);\n"
	db := newMemQuestBarDB()
	db.tables["probe_q"] = map[int32]int64{}
	lagAtInsert := -1
	db.execErr = func(sql string) error {
		if strings.HasPrefix(sql, "ALTER TABLE probe_q") {
			db.lag["probe_q"] = 2
		}
		if strings.HasPrefix(sql, "INSERT INTO probe_q") {
			lagAtInsert = db.lag["probe_q"]
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ddl, 19)
	if err != nil || got != 20 || lagAtInsert != 0 {
		t.Fatalf("version=%d err=%v WAL lag when the next statement ran=%d", got, err, lagAtInsert)
	}
	db = newMemQuestBarDB()
	db.tables["probe_q"] = map[int32]int64{}
	db.execErr = func(sql string) error {
		if strings.HasPrefix(sql, "ALTER TABLE probe_q") {
			db.lag["probe_q"] = 1000
		}
		return nil
	}
	got, err = storage.applyQuestDBMigrations(context.Background(), db, ddl, 19)
	if err == nil || !strings.Contains(err.Error(), "not applied before timeout") || got != 19 || len(db.versions) != 0 || db.count("INSERT INTO probe_q") != 0 {
		t.Fatalf("version=%d versions=%v err=%v execs=%v", got, db.versions, err, db.execs)
	}
}

// A migration INSERT into a WAL table is not readable when it returns. The runner waits for the table's WAL
// before it records the version; when the WAL never catches up the version stays unrecorded, nothing else runs,
// and the next start repeats the (idempotent) insert.
func TestQuestMigrationWaitsForInsertToApply(t *testing.T) {
	storage := barMigrationStorage(t)
	const ddl = "-- version 20\nINSERT INTO probe_q (extra) VALUES (1);\nDROP TABLE IF EXISTS after_q;\n"
	db := newMemQuestBarDB()
	db.tables["probe_q"] = map[int32]int64{}
	lagAtNext := -1
	db.execErr = func(sql string) error {
		if strings.HasPrefix(sql, "INSERT INTO probe_q") {
			db.lag["probe_q"] = 2
		}
		if strings.HasPrefix(sql, "DROP TABLE IF EXISTS after_q") {
			lagAtNext = db.lag["probe_q"]
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ddl, 19)
	if err != nil || got != 20 || lagAtNext != 0 {
		t.Fatalf("version=%d err=%v WAL lag when the next statement ran=%d", got, err, lagAtNext)
	}

	db = newMemQuestBarDB()
	db.tables["probe_q"] = map[int32]int64{}
	db.execErr = func(sql string) error {
		if strings.HasPrefix(sql, "INSERT INTO probe_q") {
			db.lag["probe_q"] = 1000
		}
		return nil
	}
	got, err = storage.applyQuestDBMigrations(context.Background(), db, ddl, 19)
	if err == nil || !strings.Contains(err.Error(), "INSERT of probe_q not applied before timeout") || got != 19 || len(db.versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.versions, err)
	}
	if db.count("DROP TABLE") != 0 {
		t.Fatalf("a later statement ran on rows that were not visible: %v", db.execs)
	}
	// the WAL caught up: the retry repeats the insert and records the version
	db.execErr = nil
	db.lag["probe_q"] = 0
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, ddl, 19); err != nil || got != 20 || db.count("INSERT INTO probe_q") != 2 {
		t.Fatalf("retry: version=%d err=%v inserts=%d", got, err, db.count("INSERT INTO probe_q"))
	}
}

// The exsymbol carry-over of version 6 is such an insert: the start-up that follows reads instrument_q and
// symbol_alias_q, and an instrument it could not see yet would be stored again under a new sid.
func TestQuestInstrumentCarryOverWaitsForItsWal(t *testing.T) {
	storage := barMigrationStorage(t)
	_, tail, ok := strings.Cut(ddlQdbMigrations, "-- version 6\n")
	if !ok {
		t.Fatal("version 6 is missing from the QuestDB migrations")
	}
	body, _, _ := strings.Cut(tail, "-- version 7\n")
	db := newMemQuestBarDB()
	db.tables["instrument_q"], db.tables["symbol_alias_q"] = map[int32]int64{}, map[int32]int64{}
	db.execErr = func(sql string) error {
		if strings.HasPrefix(sql, "INSERT INTO symbol_alias_q") {
			db.lag["symbol_alias_q"] = 1000
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, "-- version 6\n"+body, 5)
	if err == nil || !strings.Contains(err.Error(), "INSERT of symbol_alias_q not applied before timeout") || got != 5 || len(db.versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.versions, err)
	}
	if db.count("INSERT INTO instrument_q") != 1 || db.count("DROP TABLE") != 0 {
		t.Fatalf("execs = %v", db.execs)
	}
	db.execErr = nil
	db.lag["symbol_alias_q"] = 0
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, "-- version 6\n"+body, 5); err != nil || got != 6 {
		t.Fatalf("retry: version=%d err=%v", got, err)
	}
}
