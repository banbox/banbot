package storage

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/jackc/pgx/v5/pgconn"
)

// barMigrationStorage is a QuestDB storage whose visibility waits check four times and never sleep.
func barMigrationStorage(t *testing.T) *Storage {
	t.Helper()
	return newTestStorage(t, true, WithVisibilityPoll(ormtest.ScriptedPoll(4)))
}

func TestQuestBarMigrationRenamesKlineTablesAndCoverage(t *testing.T) {
	storage := barMigrationStorage(t)
	db := ormtest.LegacyQuestBarDB()
	db.Lag["kline_1m"] = 2 // the source WAL is still applying: the hook must wait before counting
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err != nil || got != 8 || !slices.Equal(db.Versions, []int64{8}) {
		t.Fatalf("version=%d versions=%v err=%v", got, db.Versions, err)
	}
	ormtest.AssertQuestBarMigrated(t, db)
	if db.Count("DROP TABLE") != 0 {
		t.Fatalf("migration dropped a table: %v", db.Execs)
	}
	// the ensure pass that follows creates the other families and leaves the migrated tables alone
	if err := ensureQuestBarTables(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	for _, table := range orm.StoredBarTables() {
		if _, ok := db.Tables[table]; !ok {
			t.Fatalf("%s missing after the ensure pass", table)
		}
	}
	ormtest.AssertQuestBarMigrated(t, db)
	// replaying an applied version is a no-op
	execs := len(db.Execs)
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 8); err != nil || got != 8 || len(db.Execs) != execs {
		t.Fatalf("applied version replayed: version=%d err=%v", got, err)
	}
}

func TestQuestBarMigrationFreshDatabaseHasNothingToRename(t *testing.T) {
	storage := barMigrationStorage(t)
	db := ormtest.NewMemQuestBarDB()
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err != nil || got != 8 || db.Count("RENAME TABLE") != 0 || db.Count("DROP TABLE") != 0 {
		t.Fatalf("fresh database: version=%d err=%v execs=%v", got, err, db.Execs)
	}
}

func TestQuestBarMigrationRetriesAfterPartialFailure(t *testing.T) {
	storage := barMigrationStorage(t)
	db := ormtest.LegacyQuestBarDB()
	want := errors.New("rename interrupted")
	db.ExecErr = func(sql string) error {
		if strings.HasPrefix(sql, `RENAME TABLE "kline_15m"`) {
			return want
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if !errors.Is(err, want) || got != 7 || len(db.Versions) != 0 {
		t.Fatalf("interrupted migration recorded: version=%d versions=%v err=%v", got, db.Versions, err)
	}
	if _, ok := db.Tables["bar_crypto_1m"]; !ok || db.Tables["kline_15m"][1] != 300 || db.Tables["kline_1d"][2] != 7 {
		t.Fatalf("partial state lost rows: %v", db.Tables)
	}
	db.ExecErr = nil
	got, err = storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err != nil || got != 8 || !slices.Equal(db.Versions, []int64{8}) {
		t.Fatalf("retry: version=%d versions=%v err=%v", got, db.Versions, err)
	}
	ormtest.AssertQuestBarMigrated(t, db)
}

// The source WAL never catches up: nothing is renamed, the version stays unrecorded and a later start succeeds.
func TestQuestBarMigrationSourceWalTimeoutLeavesEverythingRetryable(t *testing.T) {
	storage := barMigrationStorage(t)
	db := ormtest.LegacyQuestBarDB()
	db.Lag["kline_1m"] = 1000
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "WAL not fully applied") || got != 7 || len(db.Versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.Versions, err)
	}
	if db.Count("RENAME TABLE") != 0 || db.Count("DROP TABLE") != 0 || db.Count("UPDATE sranges_q") != 0 {
		t.Fatalf("migration acted on an unapplied source: %v", db.Execs)
	}
	if db.Tables["kline_1m"][1] != 100 || db.Sranges["kline_1m"] != 3 {
		t.Fatalf("source changed: %v %v", db.Tables, db.Sranges)
	}
	db.Lag["kline_1m"] = 0
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7); err != nil || got != 8 {
		t.Fatalf("retry: version=%d err=%v", got, err)
	}
	ormtest.AssertQuestBarMigrated(t, db)
}

// The renamed table does not show the source's rows in time: the step fails without recording the version and
// without dropping anything. The retry finds the source gone and completes.
func TestQuestBarMigrationRenameVisibilityTimeout(t *testing.T) {
	storage := barMigrationStorage(t)
	db := ormtest.LegacyQuestBarDB()
	db.ExecErr = func(sql string) error {
		if strings.HasPrefix(sql, `RENAME TABLE "kline_1m"`) {
			db.Lag["kline_1m"] = 1000 // carried over to the renamed table: its rows stay invisible
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "does not show the rows") || got != 7 || len(db.Versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.Versions, err)
	}
	if db.Count("DROP TABLE") != 0 || db.Count("UPDATE sranges_q") != 0 || db.Tables["bar_crypto_1m"][1] != 100 || db.Sranges["kline_1m"] != 3 {
		t.Fatalf("timeout cleared state: execs=%v tables=%v sranges=%v", db.Execs, db.Tables, db.Sranges)
	}
	db.ExecErr = nil
	db.Lag["bar_crypto_1m"] = 0
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7); err != nil || got != 8 {
		t.Fatalf("retry: version=%d err=%v", got, err)
	}
	ormtest.AssertQuestBarMigrated(t, db)
}

// A target that already holds rows is never dropped: the migration stops with both tables intact.
func TestQuestBarMigrationRefusesNonEmptyTarget(t *testing.T) {
	storage := barMigrationStorage(t)
	db := ormtest.LegacyQuestBarDB()
	db.Tables["bar_crypto_5m"] = map[int32]int64{9: 1}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "bar_crypto_5m already exists and holds rows") || got != 7 || len(db.Versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.Versions, err)
	}
	if db.Count("DROP TABLE") != 0 || db.Tables["bar_crypto_5m"][9] != 1 || db.Tables["kline_5m"][1] != 200 {
		t.Fatalf("data dropped or moved: execs=%v tables=%v", db.Execs, db.Tables)
	}
}

// An existing target that looks empty while its WAL is still applying is not dropped on that single read: the
// hook waits for the WAL, then sees the rows and refuses.
func TestQuestBarMigrationDoesNotTrustEmptyReadOfLaggingTarget(t *testing.T) {
	storage := barMigrationStorage(t)
	db := ormtest.LegacyQuestBarDB()
	db.Tables["bar_crypto_1m"] = map[int32]int64{9: 4}
	db.Lag["bar_crypto_1m"] = 2
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "already exists and holds rows") || got != 7 || db.Count("DROP TABLE") != 0 {
		t.Fatalf("version=%d err=%v execs=%v", got, err, db.Execs)
	}
	// and when the target WAL never applies, the hook times out instead of dropping
	db.Lag["bar_crypto_1m"] = 1000
	got, err = storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "WAL not fully applied") || got != 7 || db.Count("DROP TABLE") != 0 ||
		db.Tables["bar_crypto_1m"][9] != 4 || db.Tables["kline_1m"][1] != 100 {
		t.Fatalf("version=%d err=%v execs=%v tables=%v", got, err, db.Execs, db.Tables)
	}
}

// A verified-empty target (e.g. created by an earlier ensure pass) is dropped, the drop is awaited, then the
// source takes its name.
func TestQuestBarMigrationReplacesVerifiedEmptyTarget(t *testing.T) {
	storage := barMigrationStorage(t)
	db := ormtest.LegacyQuestBarDB()
	db.Tables["bar_crypto_1h"] = map[int32]int64{}
	db.Lag["bar_crypto_1h"] = 1
	db.DropLag["bar_crypto_1h"] = 2
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err != nil || got != 8 || db.Count(`DROP TABLE "bar_crypto_1h"`) != 1 || db.Count("DROP TABLE") != 1 {
		t.Fatalf("version=%d err=%v execs=%v", got, err, db.Execs)
	}
	ormtest.AssertQuestBarMigrated(t, db)
	drop := slices.Index(db.Execs, `DROP TABLE "bar_crypto_1h"`)
	if drop < 0 || !strings.HasPrefix(db.Execs[drop+1], `RENAME TABLE "kline_1h" TO "bar_crypto_1h"`) {
		t.Fatalf("drop and rename order: %v", db.Execs)
	}
}

// The coverage rewrite is an UPDATE applied through the WAL: until no row of the old name is visible the step
// is not done, a timeout leaves the version unrecorded, and the retry re-issues the idempotent UPDATE.
func TestQuestBarMigrationCoverageRewriteWaitsAndTimesOut(t *testing.T) {
	storage := barMigrationStorage(t)
	db := ormtest.LegacyQuestBarDB()
	visible := false
	stuck := &ormtest.StuckSRangesDB{MemQuestBarDB: db, Stuck: func() bool { return !visible }}
	got, err := storage.applyQuestDBMigrations(context.Background(), stuck, ormtest.QuestBarMigrationDDL, 7)
	if err == nil || !strings.Contains(err.Error(), "sranges_q still shows 3 rows of kline_1m") || got != 7 || len(db.Versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.Versions, err)
	}
	if _, ok := db.Tables["bar_crypto_1m"]; !ok || db.Tables["kline_5m"][1] != 200 {
		t.Fatalf("tables after the timeout: %v", db.Tables)
	}
	visible = true
	updates := db.Count("UPDATE sranges_q")
	if got, err = storage.applyQuestDBMigrations(context.Background(), stuck, ormtest.QuestBarMigrationDDL, 7); err != nil || got != 8 {
		t.Fatalf("retry: version=%d err=%v", got, err)
	}
	if db.Count("UPDATE sranges_q") != updates+len(orm.StoredKlineTimeframes()) {
		t.Fatalf("retry did not re-issue the coverage UPDATE: %v", db.Execs)
	}
	ormtest.AssertQuestBarMigrated(t, db)
	// the coverage wait also requires the sranges_q WAL to be applied before it trusts a zero count
	db2 := ormtest.LegacyQuestBarDB()
	db2.Lag["sranges_q"] = 2
	if got, err = storage.applyQuestDBMigrations(context.Background(), db2, ormtest.QuestBarMigrationDDL, 7); err != nil || got != 8 || db2.Lag["sranges_q"] != 0 {
		t.Fatalf("lagging sranges_q: version=%d err=%v lag=%d", got, err, db2.Lag["sranges_q"])
	}
}

func TestQuestMigrationHookNeedsQueryableConnection(t *testing.T) {
	storage := barMigrationStorage(t)
	db := &ormtest.RewriteExecStub{ExecX: func(context.Context, string, ...any) (pgconn.CommandTag, error) {
		return pgconn.CommandTag{}, nil
	}}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ormtest.QuestBarMigrationDDL, 7)
	if err == nil || got != 7 {
		t.Fatalf("hook ran without a queryable connection: version=%d err=%v", got, err)
	}
}

func TestPgBarMigrationHookStatements(t *testing.T) {
	db := &ormtest.PgBarMigrationDB{Tables: map[string]bool{"kline_1m": true, "kline_1h": true, "bar_crypto_1h": false}}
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
	if !slices.Equal(db.Execs, want) {
		t.Fatalf("statements:\n%s\nwant:\n%s", strings.Join(db.Execs, "\n"), strings.Join(want, "\n"))
	}
	if !db.Tables["bar_crypto_1m"] || !db.Tables["bar_crypto_1h"] || len(db.Tables) != 2 {
		t.Fatalf("tables = %v", db.Tables)
	}
	// a target that holds rows stops the migration before anything is dropped or renamed
	db = &ormtest.PgBarMigrationDB{Tables: map[string]bool{"kline_1m": true, "bar_crypto_1m": true}}
	if err := migratePgKlineToBarTables(context.Background(), db); err == nil || len(db.Execs) != 0 {
		t.Fatalf("non-empty target: err=%v execs=%v", err, db.Execs)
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
	db := ormtest.NewMemQuestBarDB()
	db.Tables["probe_q"] = map[int32]int64{}
	lagAtInsert := -1
	db.ExecErr = func(sql string) error {
		if strings.HasPrefix(sql, "ALTER TABLE probe_q") {
			db.Lag["probe_q"] = 2
		}
		if strings.HasPrefix(sql, "INSERT INTO probe_q") {
			lagAtInsert = db.Lag["probe_q"]
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ddl, 19)
	if err != nil || got != 20 || lagAtInsert != 0 {
		t.Fatalf("version=%d err=%v WAL lag when the next statement ran=%d", got, err, lagAtInsert)
	}
	db = ormtest.NewMemQuestBarDB()
	db.Tables["probe_q"] = map[int32]int64{}
	db.ExecErr = func(sql string) error {
		if strings.HasPrefix(sql, "ALTER TABLE probe_q") {
			db.Lag["probe_q"] = 1000
		}
		return nil
	}
	got, err = storage.applyQuestDBMigrations(context.Background(), db, ddl, 19)
	if err == nil || !strings.Contains(err.Error(), "not applied before timeout") || got != 19 || len(db.Versions) != 0 || db.Count("INSERT INTO probe_q") != 0 {
		t.Fatalf("version=%d versions=%v err=%v execs=%v", got, db.Versions, err, db.Execs)
	}
}

// A migration INSERT into a WAL table is not readable when it returns. The runner waits for the table's WAL
// before it records the version; when the WAL never catches up the version stays unrecorded, nothing else runs,
// and the next start repeats the (idempotent) insert.
func TestQuestMigrationWaitsForInsertToApply(t *testing.T) {
	storage := barMigrationStorage(t)
	const ddl = "-- version 20\nINSERT INTO probe_q (extra) VALUES (1);\nDROP TABLE IF EXISTS after_q;\n"
	db := ormtest.NewMemQuestBarDB()
	db.Tables["probe_q"] = map[int32]int64{}
	lagAtNext := -1
	db.ExecErr = func(sql string) error {
		if strings.HasPrefix(sql, "INSERT INTO probe_q") {
			db.Lag["probe_q"] = 2
		}
		if strings.HasPrefix(sql, "DROP TABLE IF EXISTS after_q") {
			lagAtNext = db.Lag["probe_q"]
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, ddl, 19)
	if err != nil || got != 20 || lagAtNext != 0 {
		t.Fatalf("version=%d err=%v WAL lag when the next statement ran=%d", got, err, lagAtNext)
	}

	db = ormtest.NewMemQuestBarDB()
	db.Tables["probe_q"] = map[int32]int64{}
	db.ExecErr = func(sql string) error {
		if strings.HasPrefix(sql, "INSERT INTO probe_q") {
			db.Lag["probe_q"] = 1000
		}
		return nil
	}
	got, err = storage.applyQuestDBMigrations(context.Background(), db, ddl, 19)
	if err == nil || !strings.Contains(err.Error(), "INSERT of probe_q not applied before timeout") || got != 19 || len(db.Versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.Versions, err)
	}
	if db.Count("DROP TABLE") != 0 {
		t.Fatalf("a later statement ran on rows that were not visible: %v", db.Execs)
	}
	// the WAL caught up: the retry repeats the insert and records the version
	db.ExecErr = nil
	db.Lag["probe_q"] = 0
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, ddl, 19); err != nil || got != 20 || db.Count("INSERT INTO probe_q") != 2 {
		t.Fatalf("retry: version=%d err=%v inserts=%d", got, err, db.Count("INSERT INTO probe_q"))
	}
}

// The exsymbol carry-over of version 6 is such an insert: the start-up that follows reads instrument_q and
// symbol_alias_q, and an instrument it could not see yet would be stored again under a new sid.
func TestQuestInstrumentCarryOverWaitsForItsWal(t *testing.T) {
	storage := barMigrationStorage(t)
	_, tail, ok := strings.Cut(DdlQdbMigrations, "-- version 6\n")
	if !ok {
		t.Fatal("version 6 is missing from the QuestDB migrations")
	}
	body, _, _ := strings.Cut(tail, "-- version 7\n")
	db := ormtest.NewMemQuestBarDB()
	db.Tables["instrument_q"], db.Tables["symbol_alias_q"] = map[int32]int64{}, map[int32]int64{}
	db.ExecErr = func(sql string) error {
		if strings.HasPrefix(sql, "INSERT INTO symbol_alias_q") {
			db.Lag["symbol_alias_q"] = 1000
		}
		return nil
	}
	got, err := storage.applyQuestDBMigrations(context.Background(), db, "-- version 6\n"+body, 5)
	if err == nil || !strings.Contains(err.Error(), "INSERT of symbol_alias_q not applied before timeout") || got != 5 || len(db.Versions) != 0 {
		t.Fatalf("version=%d versions=%v err=%v", got, db.Versions, err)
	}
	if db.Count("INSERT INTO instrument_q") != 1 || db.Count("DROP TABLE") != 0 {
		t.Fatalf("execs = %v", db.Execs)
	}
	db.ExecErr = nil
	db.Lag["symbol_alias_q"] = 0
	if got, err = storage.applyQuestDBMigrations(context.Background(), db, "-- version 6\n"+body, 5); err != nil || got != 6 {
		t.Fatalf("retry: version=%d err=%v", got, err)
	}
}
