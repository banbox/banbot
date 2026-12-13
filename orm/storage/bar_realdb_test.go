package storage

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// assertPgBarHypertables checks chunk interval, compression settings and policy of every family table.
func assertPgBarHypertables(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	for _, fam := range orm.BarFamilies() {
		for _, tf := range orm.StoredKlineTimeframes() {
			table := fam.Table(tf)
			part, _ := fam.Partition(tf)
			interval := ormtest.PgScalar[int64](t, pool, `SELECT integer_interval FROM timescaledb_information.dimensions
WHERE hypertable_schema = 'public' AND hypertable_name = $1 AND column_name = 'time'`, table)
			if interval != part.ChunkMS {
				t.Fatalf("%s chunk interval = %d, want %d", table, interval, part.ChunkMS)
			}
			state, err := loadCompressionState(context.Background(), pool, table)
			if err != nil {
				t.Fatal(err)
			}
			if !state.exists || !state.enabled || !state.settingsOK || !isBanbotNowFunc(state.integerNowFunc) || state.policyAfter != part.CompressMS {
				t.Fatalf("%s compression state %+v, want segment by sid and a policy after %d ms", table, state, part.CompressMS)
			}
		}
	}
}

func TestRealDBTimescaleBarFamilies(t *testing.T) {
	pool := ormtest.RealPgPrivateDB(t)
	ctx := context.Background()
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("fresh schema setup: %v", err)
	}
	if !ormtest.PgScalar[bool](t, pool, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')`) {
		t.Fatal("the fresh setup did not install timescaledb on a server that offers it")
	}
	ormtest.AssertPgBarColumns(t, pool)
	assertPgBarHypertables(t, pool)
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM pg_class WHERE relkind = 'r' AND relname ~ '^kline_[0-9]'`); n != 0 {
		t.Fatalf("a fresh database has %d kline tables", n)
	}
	latest := ormtest.RealDBLatestVersion(DdlPgMigrations)
	if v := ormtest.PgScalar[int64](t, pool, `SELECT max(version) FROM schema_migrations`); v != latest {
		t.Fatalf("schema version %d, want %d", v, latest)
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM pg_class WHERE relkind = 'S' AND relname = 'exsymbol_sid_seq'`); n != 0 {
		t.Fatal("the retired exsymbol_sid_seq still exists after the migrations")
	}
	// NULL semantics of the generated tables: a stock bar without turnover and limits
	ormtest.PgExec(t, pool, `INSERT INTO bar_stock_1d (sid, time, open, high, low, close, volume) VALUES (1, 86400000, 1, 2, 0.5, 1.5, 10)`)
	var amount, limitUp *float64
	if err := pool.QueryRow(ctx, `SELECT amount, limit_up FROM bar_stock_1d WHERE sid = 1`).Scan(&amount, &limitUp); err != nil || amount != nil || limitUp != nil {
		t.Fatalf("missing stock columns read back as %v %v err=%v, want NULL", amount, limitUp, err)
	}
	ormtest.PgExec(t, pool, `INSERT INTO bar_crypto_1d (sid, time, open, high, low, close, volume) VALUES (1, 86400000, 1, 2, 0.5, 1.5, 10)`)
	if q := ormtest.PgScalar[float64](t, pool, `SELECT quote + buy_volume + trade_num FROM bar_crypto_1d WHERE sid = 1`); q != 0 {
		t.Fatalf("ZeroFill columns default to %v, want 0", q)
	}
	ormtest.PgExec(t, pool, `DELETE FROM bar_crypto_1d`)

	// --- upgrade of a database of the single-family layout -------------------------------------------------
	// bar_crypto_1m / bar_crypto_5m are absent, the other bar_crypto tables exist and are empty: both paths.
	ormtest.PgExec(t, pool, `DROP TABLE bar_crypto_1m`)
	ormtest.PgExec(t, pool, `DROP TABLE bar_crypto_5m`)
	crypto := orm.BarFamilyByName(orm.BarFamilyCrypto)
	for i, tf := range orm.StoredKlineTimeframes() {
		table := "kline_" + tf
		for _, stmt := range strings.Split(fmt.Sprintf(ormtest.LegacyPgKlineDDL, table), ";\n") {
			ormtest.PgExec(t, pool, stmt)
		}
		part, _ := crypto.Partition(tf)
		ormtest.PgExec(t, pool, fmt.Sprintf(`SELECT create_hypertable('%s', by_range('time', %d))`, table, part.ChunkMS))
		ormtest.PgExec(t, pool, fmt.Sprintf(`ALTER TABLE public.%s SET (timescaledb.compress, timescaledb.compress_orderby = 'time DESC', timescaledb.compress_segmentby = 'sid')`, table))
		ormtest.PgExec(t, pool, `SELECT set_integer_now_func($1::regclass, 'public.banbot_now_ms'::regproc, replace_if_exists => TRUE)`, "public."+table)
		ormtest.PgExec(t, pool, fmt.Sprintf(`SELECT add_compression_policy('public.%s', %d::bigint, if_not_exists => TRUE)`, table, part.CompressMS))
		// rows of two instruments in two chunks, years apart, plus an extension column on the hourly table
		ormtest.PgExec(t, pool, fmt.Sprintf(`INSERT INTO %s (sid, time, open, high, low, close, volume, quote, buy_volume, trade_num)
SELECT s, 1500000000000 + g * 86400000::bigint * 400, 1, 2, 0.5, 1.5, 10 + g, 15, 4, 3 FROM generate_series(1, 2) s, generate_series(0, %d) g`, table, 3+i))
		ormtest.PgExec(t, pool, `INSERT INTO sranges (sid, tbl, timeframe, start_ms, stop_ms, has_data) VALUES (1, $1, $2, 1, 2, true), (2, $1, $2, 1, 2, true), (2, $1, $2, 5, 9, false)`, table, tf)
	}
	ormtest.PgExec(t, pool, `ALTER TABLE kline_1h ADD COLUMN funding float8`)
	ormtest.PgExec(t, pool, `UPDATE kline_1h SET funding = 0.25 WHERE sid = 2`)
	// compressed chunks must survive the rename
	ormtest.PgExec(t, pool, `SELECT compress_chunk(c, if_not_compressed => TRUE) FROM show_chunks('kline_1d', older_than => 1600000000000::bigint) c`)
	ormtest.PgExec(t, pool, `INSERT INTO sranges (sid, tbl, timeframe, start_ms, stop_ms, has_data) VALUES (3, 'oi_1h', '1h', 1, 2, true)`)
	ormtest.PgExec(t, pool, `DELETE FROM schema_migrations WHERE version >= 13`)

	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	for i, tf := range orm.StoredKlineTimeframes() {
		if ormtest.PgScalar[bool](t, pool, `SELECT to_regclass($1) IS NOT NULL`, "public.kline_"+tf) {
			t.Fatalf("kline_%s survived the upgrade", tf)
		}
		want := int64(2 * (4 + i))
		if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM bar_crypto_`+tf); n != want {
			t.Fatalf("bar_crypto_%s holds %d rows, want %d", tf, n, want)
		}
		if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl = $1`, "bar_crypto_"+tf); n != 3 {
			t.Fatalf("sranges rows of bar_crypto_%s = %d, want 3", tf, n)
		}
		for _, idx := range []string{"_sid_idx", "_sid_time_pkey"} {
			if !ormtest.PgScalar[bool](t, pool, `SELECT to_regclass($1) IS NOT NULL`, "public.bar_crypto_"+tf+idx) {
				t.Fatalf("index bar_crypto_%s%s is missing after the rename", tf, idx)
			}
		}
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl LIKE 'kline%'`); n != 0 {
		t.Fatalf("%d sranges rows still name a kline table", n)
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl = 'oi_1h'`); n != 1 {
		t.Fatalf("coverage of another series changed: %d", n)
	}
	if v := ormtest.PgScalar[float64](t, pool, `SELECT sum(funding) FROM bar_crypto_1h WHERE sid = 2`); v != 0.25*7 {
		t.Fatalf("extension column lost in the rename: sum=%v", v)
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'bar_crypto_1d' AND is_compressed`); n == 0 {
		t.Fatal("no compressed chunk under the renamed daily table")
	}
	if v := ormtest.PgScalar[float64](t, pool, `SELECT sum(volume) FROM bar_crypto_1d WHERE sid = 1`); v != 10+11+12+13+14+15+16+17 {
		t.Fatalf("rows of the renamed daily table (compressed chunks included) sum to %v", v)
	}
	assertPgBarHypertables(t, pool)
	// the upgraded tables take writes through the new unique constraint
	ormtest.PgExec(t, pool, `INSERT INTO bar_crypto_1m (sid, time, open, high, low, close, volume) VALUES (9, 1700000000000, 1, 1, 1, 1, 1)`)
	if _, err := pool.Exec(ctx, `INSERT INTO bar_crypto_1m (sid, time, open, high, low, close, volume) VALUES (9, 1700000000000, 1, 1, 1, 1, 1)`); err == nil {
		t.Fatal("the renamed table lost its unique (sid, time) constraint")
	}
	if v := ormtest.PgScalar[int64](t, pool, `SELECT max(version) FROM schema_migrations`); v != latest {
		t.Fatalf("schema version %d after the upgrade, want %d", v, latest)
	}

	// --- a target that holds rows blocks the migration, in one transaction ---------------------------------
	for _, stmt := range strings.Split(fmt.Sprintf(ormtest.LegacyPgKlineDDL, "kline_5m"), ";\n") {
		ormtest.PgExec(t, pool, stmt)
	}
	ormtest.PgExec(t, pool, `INSERT INTO kline_5m (sid, time, open, high, low, close, volume) VALUES (7, 1, 1, 1, 1, 1, 1)`)
	ormtest.PgExec(t, pool, `INSERT INTO sranges (sid, tbl, timeframe, start_ms, stop_ms) VALUES (7, 'kline_1m', '1m', 1, 2)`)
	ormtest.PgExec(t, pool, `DELETE FROM schema_migrations WHERE version >= 13`)
	err := runPgMigrations(ctx, pool)
	if err == nil || !strings.Contains(err.Short(), "bar_crypto_5m already exists and holds rows") {
		t.Fatalf("migration over a non-empty target: %v", err)
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM kline_5m`); n != 1 {
		t.Fatalf("source rows after the refused migration: %d", n)
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl = 'kline_1m'`); n != 1 {
		t.Fatal("the refused migration left a partial sranges rewrite behind")
	}
	if v := ormtest.PgScalar[int64](t, pool, `SELECT max(version) FROM schema_migrations`); v != 12 {
		t.Fatalf("refused migration recorded version %d", v)
	}
}

// A PostgreSQL server without TimescaleDB: the schema setup succeeds and the bar tables are plain tables.
func TestRealDBPlainPostgresBarFamilies(t *testing.T) {
	pool := ormtest.RealPgPrivateDB(t)
	ctx := context.Background()
	// runPgMigrations takes the concrete pool, so a schema handle answering timescaleProber cannot be injected.
	t.Skip("plain-PostgreSQL schema setup needs a server without the timescaledb extension (no production seam to fake it)")
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("schema setup without timescaledb: %v", err)
	}
	if ormtest.PgScalar[bool](t, pool, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')`) {
		t.Fatal("the extension was installed although it was reported unavailable")
	}
	ormtest.AssertPgBarColumns(t, pool)
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM pg_class WHERE relkind = 'r' AND relname LIKE 'bar\_%'`); n != int64(len(orm.StoredBarTables())) {
		t.Fatalf("plain bar tables = %d, want %d", n, len(orm.StoredBarTables()))
	}
	// upgrade of a plain single-family database
	ormtest.PgExec(t, pool, `DROP TABLE bar_crypto_1m`)
	for _, stmt := range strings.Split(fmt.Sprintf(ormtest.LegacyPgKlineDDL, "kline_1m"), ";\n") {
		ormtest.PgExec(t, pool, stmt)
	}
	ormtest.PgExec(t, pool, `INSERT INTO kline_1m (sid, time, open, high, low, close, volume) VALUES (7, 60000, 1, 1, 1, 1, 1)`)
	ormtest.PgExec(t, pool, `INSERT INTO sranges (sid, tbl, timeframe, start_ms, stop_ms) VALUES (7, 'kline_1m', '1m', 60000, 120000)`)
	ormtest.PgExec(t, pool, `DELETE FROM schema_migrations WHERE version >= 13`)
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("upgrade without timescaledb: %v", err)
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM bar_crypto_1m WHERE sid = 7`); n != 1 {
		t.Fatalf("renamed plain table holds %d rows", n)
	}
	if n := ormtest.PgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl = 'bar_crypto_1m' AND sid = 7`); n != 1 {
		t.Fatalf("sranges rows after the plain upgrade: %d", n)
	}
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("second setup run: %v", err)
	}
}

// The schema pass and the migration primitives against a (possibly shared) QuestDB: every write is immediately
// followed by the migration step, so the step's own WAL waits are what makes the result correct.
func TestRealDBQuestBarFamilies(t *testing.T) {
	storage, _ := RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	ctx := context.Background()
	pool := storage.Pool()
	ormtest.AssertQuestBarTables(t, pool)

	run := ormtest.RealDBRunID()
	src, dst := "p51k_"+run, "p51b_"+run
	t.Cleanup(func() {
		for _, table := range []string{src, dst} {
			_, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+table)
		}
	})
	insert := func(table string, sid, rows int) {
		ormtest.QuestExec(t, pool, fmt.Sprintf(`INSERT INTO %s SELECT %d, timestamp_sequence('2024-01-01', 60000000L), 1, 2, 0.5, 1.5, x, 1, 1, 1 FROM long_sequence(%d)`, table, sid, rows))
	}
	// 1. plain rename right after the writes
	ormtest.QuestExec(t, pool, fmt.Sprintf(ormtest.LegacyQuestKlineDDL, src, "week"))
	insert(src, 1, 3000)
	insert(src, 2, 17)
	if err := storage.renameQuestBarTable(ctx, pool, src, dst); err != nil {
		t.Fatalf("rename: %v", err)
	}
	ormtest.QuestCountEventually(t, pool, 3017, "SELECT count(*) FROM "+dst)
	ormtest.QuestCountEventually(t, pool, 0, "SELECT count(*) FROM tables() WHERE table_name = $1", src)
	var unit string
	var dedup bool
	if err := pool.QueryRow(ctx, `SELECT partitionBy, dedup FROM tables() WHERE table_name = $1`, dst).Scan(&unit, &dedup); err != nil || unit != "WEEK" || !dedup {
		t.Fatalf("renamed table: partitionBy=%s dedup=%v err=%v", unit, dedup, err)
	}
	// 2. the step is idempotent once the source is gone
	if err := storage.renameQuestBarTable(ctx, pool, src, dst); err != nil {
		t.Fatalf("second rename: %v", err)
	}
	// 3. a target that holds rows (written a moment ago, possibly not applied yet) is never dropped
	ormtest.QuestExec(t, pool, fmt.Sprintf(ormtest.LegacyQuestKlineDDL, src, "week"))
	insert(src, 5, 9)
	err := storage.renameQuestBarTable(ctx, pool, src, dst)
	if err == nil || !strings.Contains(err.Error(), "already exists and holds rows") {
		t.Fatalf("rename over a non-empty target: %v", err)
	}
	ormtest.QuestCountEventually(t, pool, 3017, "SELECT count(*) FROM "+dst)
	ormtest.QuestCountEventually(t, pool, 9, "SELECT count(*) FROM "+src)
	// 4. an empty target is replaced
	ormtest.QuestExec(t, pool, "DROP TABLE "+dst)
	ormtest.QuestCountEventually(t, pool, 0, "SELECT count(*) FROM tables() WHERE table_name = $1", dst)
	ormtest.QuestExec(t, pool, fmt.Sprintf(ormtest.LegacyQuestKlineDDL, dst, "week"))
	if err := storage.renameQuestBarTable(ctx, pool, src, dst); err != nil {
		t.Fatalf("rename over an empty target: %v", err)
	}
	ormtest.QuestCountEventually(t, pool, 9, "SELECT count(*) FROM "+dst)

	// 5. coverage rows: the UPDATE is issued right after the inserts and awaited by the step
	oldTbl, newTbl := "p51kline_"+run, "p51bar_"+run
	ormtest.QuestExec(t, pool, `INSERT INTO sranges_q (sid, ts, tbl, timeframe, start_ms, stop_ms, has_data, is_deleted) VALUES
(-51, '2024-01-01T00:00:00.000000Z', $1, '1m', 1, 2, true, false),
(-51, '2024-01-01T00:00:01.000000Z', $1, '1m', 1, 2, true, true),
(-52, '2024-01-01T00:00:00.000000Z', $1, '1m', 5, 9, false, false),
(-52, '2024-01-01T00:00:00.000000Z', $2, '1m', 5, 9, true, false)`, oldTbl, "p51other_"+run)
	ormtest.QuestCountEventually(t, pool, 3, `SELECT count(*) FROM sranges_q WHERE tbl = $1`, oldTbl)
	if err := storage.rewriteQuestSRangesTable(ctx, pool, oldTbl, newTbl); err != nil {
		t.Fatalf("coverage rewrite: %v", err)
	}
	// no polling here: the step returned, so the result must already be visible
	var left, moved, other int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM sranges_q WHERE tbl = $1`, oldTbl).Scan(&left); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM sranges_q WHERE tbl = $1`, newTbl).Scan(&moved); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM sranges_q WHERE tbl = $1`, "p51other_"+run).Scan(&other); err != nil {
		t.Fatal(err)
	}
	if left != 0 || moved != 3 || other != 1 {
		t.Fatalf("coverage rows after the rewrite: old=%d new=%d other=%d", left, moved, other)
	}
	var live int64
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM (SELECT * FROM sranges_q LATEST BY sid, tbl, timeframe, start_ms WHERE tbl = $1) WHERE coalesce(is_deleted, false) = false`, newTbl).Scan(&live); err != nil || live != 1 {
		t.Fatalf("live coverage rows under the new name = %d err=%v, want 1 (the tombstone still hides its row)", live, err)
	}
	if err := storage.rewriteQuestSRangesTable(ctx, pool, oldTbl, newTbl); err != nil {
		t.Fatalf("second coverage rewrite: %v", err)
	}
}

// The whole upgrade of a single-family QuestDB database through the production runner. DESTRUCTIVE: see
// BANBOT_TEST_QDB_WIPE_URL above.
func TestRealDBQuestKlineMigration(t *testing.T) {
	testutil.RequireIntegration(t)
	dsn := os.Getenv(ormtest.RealDBQuestWipeEnv)
	if dsn == "" {
		t.Skipf("set %s to a disposable QuestDB to run the full kline migration", ormtest.RealDBQuestWipeEnv)
	}
	ctx := context.Background()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.ConnConfig.DefaultQueryExecMode = pgx.QueryExecModeExec
	cfg.ConnConfig.StatementCacheCapacity = 0
	cfg.ConnConfig.DescriptionCacheCapacity = 0
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	storage := NewStorage(pool, true, "test:"+t.Name()+":"+ormtest.RealDBRunID())
	t.Cleanup(func() { _ = os.RemoveAll(storage.ProcessLockRoot()) })
	// start from an empty server: every table is dropped
	rows, err := pool.Query(ctx, "SELECT table_name FROM tables()")
	if err != nil {
		t.Fatal(err)
	}
	drop, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		t.Fatal(err)
	}
	for _, table := range drop {
		ormtest.QuestExec(t, pool, "DROP TABLE IF EXISTS "+QuoteIdent(table))
	}
	ormtest.QuestCountEventually(t, pool, 0, "SELECT count(*) FROM tables()")
	// the single-family layout: kline tables with rows (one with an extension column) and their coverage rows
	legacyUnits := map[string]string{"1m": "week", "5m": "month", "15m": "month", "1h": "year", "1d": "year"}
	ormtest.QuestExec(t, pool, `CREATE TABLE sranges_q (sid INT, ts TIMESTAMP, tbl SYMBOL, timeframe SYMBOL, start_ms LONG, stop_ms LONG,
has_data BOOLEAN, is_deleted BOOLEAN) TIMESTAMP(ts) PARTITION BY MONTH WAL DEDUP UPSERT KEYS(sid, tbl, timeframe, start_ms, ts)`)
	for i, tf := range orm.StoredKlineTimeframes() {
		table := "kline_" + tf
		ormtest.QuestExec(t, pool, fmt.Sprintf(ormtest.LegacyQuestKlineDDL, table, legacyUnits[tf]))
		if tf == "1h" {
			ormtest.QuestExec(t, pool, "ALTER TABLE kline_1h ADD COLUMN funding DOUBLE")
			ormtest.QuestExec(t, pool, `INSERT INTO kline_1h SELECT 2, timestamp_sequence('2023-01-01', 3600000000L), 1, 2, 0.5, 1.5, x, 1, 1, 1, 0.25 FROM long_sequence(40)`)
		}
		ormtest.QuestExec(t, pool, fmt.Sprintf(`INSERT INTO %s (sid, ts, open, high, low, close, volume, quote, buy_volume, trade_num)
SELECT 1, timestamp_sequence('2024-01-01', 86400000000L), 1, 2, 0.5, 1.5, x, 1, 1, 1 FROM long_sequence(%d)`, table, 1000*(i+1)))
		ormtest.QuestExec(t, pool, `INSERT INTO sranges_q VALUES (1, '2024-01-01T00:00:00.000000Z', $1, $2, 1, 2, true, false),
(1, '2024-01-01T00:00:01.000000Z', $1, $2, 1, 2, true, true), (2, '2024-01-01T00:00:00.000000Z', $1, $2, 3, 4, false, false)`, table, tf)
	}
	ormtest.QuestExec(t, pool, `INSERT INTO sranges_q VALUES (3, '2024-01-01T00:00:00.000000Z', 'oi_1h', '1h', 1, 2, true, false)`)
	// no wait: the runner starts while the rows above are still in the WAL
	if err := storage.RunQdbMigrations(ctx); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	// the runner returned: everything below is read once, without polling
	one := func(sql string, args ...any) int64 {
		t.Helper()
		var n int64
		if err := pool.QueryRow(ctx, sql, args...).Scan(&n); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		return n
	}
	for i, tf := range orm.StoredKlineTimeframes() {
		if n := one("SELECT count(*) FROM tables() WHERE table_name = $1", "kline_"+tf); n != 0 {
			t.Fatalf("kline_%s survived the upgrade", tf)
		}
		want := int64(1000 * (i + 1))
		if tf == "1h" {
			want += 40
		}
		if n := one("SELECT count(*) FROM bar_crypto_" + tf); n != want {
			t.Fatalf("bar_crypto_%s holds %d rows, want %d", tf, n, want)
		}
		if n := one("SELECT count(*) FROM sranges_q WHERE tbl = $1", "bar_crypto_"+tf); n != 3 {
			t.Fatalf("coverage rows of bar_crypto_%s = %d, want 3", tf, n)
		}
		if n := one("SELECT count(*) FROM sranges_q WHERE tbl = $1", "kline_"+tf); n != 0 {
			t.Fatalf("%d coverage rows still name kline_%s", n, tf)
		}
	}
	if n := one("SELECT count(*) FROM sranges_q WHERE tbl = 'oi_1h'"); n != 1 {
		t.Fatalf("coverage of another series changed: %d", n)
	}
	var funding float64
	if err := pool.QueryRow(ctx, "SELECT sum(funding) FROM bar_crypto_1h WHERE sid = 2").Scan(&funding); err != nil || funding != 10 {
		t.Fatalf("extension column after the rename: sum=%v err=%v", funding, err)
	}
	ormtest.AssertQuestBarTables(t, pool)
	latest := ormtest.RealDBLatestVersion(DdlQdbMigrations)
	ormtest.QuestCountEventually(t, pool, 1, "SELECT count(*) FROM schema_migrations WHERE version = $1", int64(8))
	ormtest.QuestCountEventually(t, pool, latest, "SELECT max(version) FROM schema_migrations")
	// writes through the dedup keys of a migrated table
	ormtest.QuestExec(t, pool, `INSERT INTO bar_crypto_1m (sid, ts, open, high, low, close, volume) VALUES (1, '2024-01-01T00:00:00.000000Z', 9, 9, 9, 9, 9)`)
	ormtest.QuestCountEventually(t, pool, 1, "SELECT count(*) FROM bar_crypto_1m WHERE sid = 1 AND open = 9")
	if n := one("SELECT count(*) FROM bar_crypto_1m"); n != 1000 {
		t.Fatalf("upsert on the migrated table duplicated a row: %d", n)
	}
	// a second start finds nothing to do
	if err := storage.RunQdbMigrations(ctx); err != nil {
		t.Fatalf("second run: %v", err)
	}
	ormtest.QuestCountEventually(t, pool, 1, "SELECT count(*) FROM schema_migrations WHERE version = $1", int64(8))
}
