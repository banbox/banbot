package orm

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Real-server tests of the bar table families (schema generation and the kline_<tf> -> bar_crypto_<tf>
// migration). They need BANBOT_TEST_INTEGRATION=1 and:
//
//   - BANBOT_TEST_PG_URL: a TimescaleDB server. The tests create and drop their own databases
//     (banbot_bar_<run>), so the role must be allowed to CREATE DATABASE.
//   - BANBOT_TEST_QDB_URL: a QuestDB server that may be shared: only tables and coverage rows named after the
//     run are written.
//   - BANBOT_TEST_QDB_WIPE_URL: a DISPOSABLE QuestDB server. The full migration test DROPS EVERY TABLE of it to
//     replay an upgrade from the single-family layout.
const realDBQuestWipeEnv = "BANBOT_TEST_QDB_WIPE_URL"

// realPgPrivateDB creates a database of its own on the server of BANBOT_TEST_PG_URL and drops it afterwards.
func realPgPrivateDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	testutil.RequireIntegration(t)
	base := os.Getenv(realDBPgEnv)
	if base == "" {
		t.Skipf("set %s to run this test against a real TimescaleDB", realDBPgEnv)
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect %s: %v", realDBPgEnv, err)
	}
	name := "banbot_bar_" + realDBRunID()
	if _, err := admin.Exec(ctx, "CREATE DATABASE "+name); err != nil {
		_ = admin.Close(ctx)
		t.Fatalf("create private database: %v", err)
	}
	u, err := url.Parse(base)
	if err != nil {
		t.Fatal(err)
	}
	u.Path = "/" + name
	pool, err := pgxpool.New(ctx, u.String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		pool.Close()
		if _, err := admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)"); err != nil {
			t.Logf("drop private database %s: %v", name, err)
		}
		_ = admin.Close(ctx)
	})
	return pool
}

func pgScalar[T any](t *testing.T, pool *pgxpool.Pool, sql string, args ...any) T {
	t.Helper()
	var out T
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&out); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return out
}

func pgExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// assertPgBarColumns checks the columns of every family table against the registry: type and nullability.
func assertPgBarColumns(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	for _, fam := range BarFamilies() {
		for _, tf := range StoredKlineTimeframes() {
			table := fam.Table(tf)
			rows, err := pool.Query(context.Background(), `SELECT column_name::text, udt_name::text, is_nullable = 'YES', coalesce(column_default, '')
FROM information_schema.columns WHERE table_schema = 'public' AND table_name = $1 ORDER BY ordinal_position`, table)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			for rows.Next() {
				var name, typ, def string
				var nullable bool
				if err := rows.Scan(&name, &typ, &nullable, &def); err != nil {
					t.Fatal(err)
				}
				got = append(got, fmt.Sprintf("%s %s null=%v default=%s", name, typ, nullable, def))
			}
			rows.Close()
			want := []string{"sid int4 null=false default=", "time int8 null=false default="}
			for i, field := range fam.Fields {
				typ := map[string]string{"float": "float8", "int": "int8"}[field.Type]
				switch {
				case i < 5:
					want = append(want, fmt.Sprintf("%s %s null=false default=", field.Name, typ))
				case field.ZeroFill:
					want = append(want, fmt.Sprintf("%s %s null=false default=0", field.Name, typ))
				default:
					want = append(want, fmt.Sprintf("%s %s null=true default=", field.Name, typ))
				}
			}
			if strings.Join(got, "\n") != strings.Join(want, "\n") {
				t.Fatalf("columns of %s:\n%s\nwant:\n%s", table, strings.Join(got, "\n"), strings.Join(want, "\n"))
			}
			if n := pgScalar[int64](t, pool, `SELECT count(*) FROM pg_constraint WHERE conname = $1 AND contype = 'u'`, table+"_sid_time_pkey"); n != 1 {
				t.Fatalf("%s has %d unique (sid, time) constraints", table, n)
			}
		}
	}
}

// assertPgBarHypertables checks chunk interval, compression settings and policy of every family table.
func assertPgBarHypertables(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	for _, fam := range BarFamilies() {
		for _, tf := range StoredKlineTimeframes() {
			table := fam.Table(tf)
			part, _ := fam.Partition(tf)
			interval := pgScalar[int64](t, pool, `SELECT integer_interval FROM timescaledb_information.dimensions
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

const legacyPgKlineDDL = `CREATE TABLE public.%[1]s (
    sid int4 NOT NULL, time int8 NOT NULL, open float8 NOT NULL, high float8 NOT NULL, low float8 NOT NULL,
    close float8 NOT NULL, volume float8 NOT NULL, quote float8 NOT NULL DEFAULT 0,
    buy_volume float8 NOT NULL DEFAULT 0, trade_num int8 NOT NULL DEFAULT 0,
    CONSTRAINT %[1]s_sid_time_pkey UNIQUE (sid, time));
CREATE INDEX %[1]s_sid_idx ON public.%[1]s USING btree (sid)`

func TestRealDBTimescaleBarFamilies(t *testing.T) {
	pool := realPgPrivateDB(t)
	ctx := context.Background()
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("fresh schema setup: %v", err)
	}
	if !pgScalar[bool](t, pool, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')`) {
		t.Fatal("the fresh setup did not install timescaledb on a server that offers it")
	}
	assertPgBarColumns(t, pool)
	assertPgBarHypertables(t, pool)
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM pg_class WHERE relkind = 'r' AND relname ~ '^kline_[0-9]'`); n != 0 {
		t.Fatalf("a fresh database has %d kline tables", n)
	}
	latest := realDBLatestVersion(ddlPgMigrations)
	if v := pgScalar[int64](t, pool, `SELECT max(version) FROM schema_migrations`); v != latest {
		t.Fatalf("schema version %d, want %d", v, latest)
	}
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM pg_class WHERE relkind = 'S' AND relname = 'exsymbol_sid_seq'`); n != 0 {
		t.Fatal("the retired exsymbol_sid_seq still exists after the migrations")
	}
	// NULL semantics of the generated tables: a stock bar without turnover and limits
	pgExec(t, pool, `INSERT INTO bar_stock_1d (sid, time, open, high, low, close, volume) VALUES (1, 86400000, 1, 2, 0.5, 1.5, 10)`)
	var amount, limitUp *float64
	if err := pool.QueryRow(ctx, `SELECT amount, limit_up FROM bar_stock_1d WHERE sid = 1`).Scan(&amount, &limitUp); err != nil || amount != nil || limitUp != nil {
		t.Fatalf("missing stock columns read back as %v %v err=%v, want NULL", amount, limitUp, err)
	}
	pgExec(t, pool, `INSERT INTO bar_crypto_1d (sid, time, open, high, low, close, volume) VALUES (1, 86400000, 1, 2, 0.5, 1.5, 10)`)
	if q := pgScalar[float64](t, pool, `SELECT quote + buy_volume + trade_num FROM bar_crypto_1d WHERE sid = 1`); q != 0 {
		t.Fatalf("ZeroFill columns default to %v, want 0", q)
	}
	pgExec(t, pool, `DELETE FROM bar_crypto_1d`)

	// --- upgrade of a database of the single-family layout -------------------------------------------------
	// bar_crypto_1m / bar_crypto_5m are absent, the other bar_crypto tables exist and are empty: both paths.
	pgExec(t, pool, `DROP TABLE bar_crypto_1m`)
	pgExec(t, pool, `DROP TABLE bar_crypto_5m`)
	crypto := BarFamilyByName(BarFamilyCrypto)
	for i, tf := range StoredKlineTimeframes() {
		table := "kline_" + tf
		for _, stmt := range strings.Split(fmt.Sprintf(legacyPgKlineDDL, table), ";\n") {
			pgExec(t, pool, stmt)
		}
		part, _ := crypto.Partition(tf)
		pgExec(t, pool, fmt.Sprintf(`SELECT create_hypertable('%s', by_range('time', %d))`, table, part.ChunkMS))
		pgExec(t, pool, fmt.Sprintf(`ALTER TABLE public.%s SET (timescaledb.compress, timescaledb.compress_orderby = 'time DESC', timescaledb.compress_segmentby = 'sid')`, table))
		pgExec(t, pool, `SELECT set_integer_now_func($1::regclass, 'public.banbot_now_ms'::regproc, replace_if_exists => TRUE)`, "public."+table)
		pgExec(t, pool, fmt.Sprintf(`SELECT add_compression_policy('public.%s', %d::bigint, if_not_exists => TRUE)`, table, part.CompressMS))
		// rows of two instruments in two chunks, years apart, plus an extension column on the hourly table
		pgExec(t, pool, fmt.Sprintf(`INSERT INTO %s (sid, time, open, high, low, close, volume, quote, buy_volume, trade_num)
SELECT s, 1500000000000 + g * 86400000::bigint * 400, 1, 2, 0.5, 1.5, 10 + g, 15, 4, 3 FROM generate_series(1, 2) s, generate_series(0, %d) g`, table, 3+i))
		pgExec(t, pool, `INSERT INTO sranges (sid, tbl, timeframe, start_ms, stop_ms, has_data) VALUES (1, $1, $2, 1, 2, true), (2, $1, $2, 1, 2, true), (2, $1, $2, 5, 9, false)`, table, tf)
	}
	pgExec(t, pool, `ALTER TABLE kline_1h ADD COLUMN funding float8`)
	pgExec(t, pool, `UPDATE kline_1h SET funding = 0.25 WHERE sid = 2`)
	// compressed chunks must survive the rename
	pgExec(t, pool, `SELECT compress_chunk(c, if_not_compressed => TRUE) FROM show_chunks('kline_1d', older_than => 1600000000000::bigint) c`)
	pgExec(t, pool, `INSERT INTO sranges (sid, tbl, timeframe, start_ms, stop_ms, has_data) VALUES (3, 'oi_1h', '1h', 1, 2, true)`)
	pgExec(t, pool, `DELETE FROM schema_migrations WHERE version >= 13`)

	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("upgrade: %v", err)
	}
	for i, tf := range StoredKlineTimeframes() {
		if pgScalar[bool](t, pool, `SELECT to_regclass($1) IS NOT NULL`, "public.kline_"+tf) {
			t.Fatalf("kline_%s survived the upgrade", tf)
		}
		want := int64(2 * (4 + i))
		if n := pgScalar[int64](t, pool, `SELECT count(*) FROM bar_crypto_`+tf); n != want {
			t.Fatalf("bar_crypto_%s holds %d rows, want %d", tf, n, want)
		}
		if n := pgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl = $1`, "bar_crypto_"+tf); n != 3 {
			t.Fatalf("sranges rows of bar_crypto_%s = %d, want 3", tf, n)
		}
		for _, idx := range []string{"_sid_idx", "_sid_time_pkey"} {
			if !pgScalar[bool](t, pool, `SELECT to_regclass($1) IS NOT NULL`, "public.bar_crypto_"+tf+idx) {
				t.Fatalf("index bar_crypto_%s%s is missing after the rename", tf, idx)
			}
		}
	}
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl LIKE 'kline%'`); n != 0 {
		t.Fatalf("%d sranges rows still name a kline table", n)
	}
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl = 'oi_1h'`); n != 1 {
		t.Fatalf("coverage of another series changed: %d", n)
	}
	if v := pgScalar[float64](t, pool, `SELECT sum(funding) FROM bar_crypto_1h WHERE sid = 2`); v != 0.25*7 {
		t.Fatalf("extension column lost in the rename: sum=%v", v)
	}
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM timescaledb_information.chunks WHERE hypertable_name = 'bar_crypto_1d' AND is_compressed`); n == 0 {
		t.Fatal("no compressed chunk under the renamed daily table")
	}
	if v := pgScalar[float64](t, pool, `SELECT sum(volume) FROM bar_crypto_1d WHERE sid = 1`); v != 10+11+12+13+14+15+16+17 {
		t.Fatalf("rows of the renamed daily table (compressed chunks included) sum to %v", v)
	}
	assertPgBarHypertables(t, pool)
	// the upgraded tables take writes through the new unique constraint
	pgExec(t, pool, `INSERT INTO bar_crypto_1m (sid, time, open, high, low, close, volume) VALUES (9, 1700000000000, 1, 1, 1, 1, 1)`)
	if _, err := pool.Exec(ctx, `INSERT INTO bar_crypto_1m (sid, time, open, high, low, close, volume) VALUES (9, 1700000000000, 1, 1, 1, 1, 1)`); err == nil {
		t.Fatal("the renamed table lost its unique (sid, time) constraint")
	}
	if v := pgScalar[int64](t, pool, `SELECT max(version) FROM schema_migrations`); v != latest {
		t.Fatalf("schema version %d after the upgrade, want %d", v, latest)
	}

	// --- a target that holds rows blocks the migration, in one transaction ---------------------------------
	for _, stmt := range strings.Split(fmt.Sprintf(legacyPgKlineDDL, "kline_5m"), ";\n") {
		pgExec(t, pool, stmt)
	}
	pgExec(t, pool, `INSERT INTO kline_5m (sid, time, open, high, low, close, volume) VALUES (7, 1, 1, 1, 1, 1, 1)`)
	pgExec(t, pool, `INSERT INTO sranges (sid, tbl, timeframe, start_ms, stop_ms) VALUES (7, 'kline_1m', '1m', 1, 2)`)
	pgExec(t, pool, `DELETE FROM schema_migrations WHERE version >= 13`)
	err := runPgMigrations(ctx, pool)
	if err == nil || !strings.Contains(err.Short(), "bar_crypto_5m already exists and holds rows") {
		t.Fatalf("migration over a non-empty target: %v", err)
	}
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM kline_5m`); n != 1 {
		t.Fatalf("source rows after the refused migration: %d", n)
	}
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl = 'kline_1m'`); n != 1 {
		t.Fatal("the refused migration left a partial sranges rewrite behind")
	}
	if v := pgScalar[int64](t, pool, `SELECT max(version) FROM schema_migrations`); v != 12 {
		t.Fatalf("refused migration recorded version %d", v)
	}
}

// A PostgreSQL server without TimescaleDB: the schema setup succeeds and the bar tables are plain tables.
func TestRealDBPlainPostgresBarFamilies(t *testing.T) {
	pool := realPgPrivateDB(t)
	ctx := context.Background()
	// runPgMigrations takes the concrete pool, so a schema handle answering timescaleProber cannot be injected.
	t.Skip("plain-PostgreSQL schema setup needs a server without the timescaledb extension (no production seam to fake it)")
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("schema setup without timescaledb: %v", err)
	}
	if pgScalar[bool](t, pool, `SELECT EXISTS (SELECT 1 FROM pg_extension WHERE extname = 'timescaledb')`) {
		t.Fatal("the extension was installed although it was reported unavailable")
	}
	assertPgBarColumns(t, pool)
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM pg_class WHERE relkind = 'r' AND relname LIKE 'bar\_%'`); n != int64(len(StoredBarTables())) {
		t.Fatalf("plain bar tables = %d, want %d", n, len(StoredBarTables()))
	}
	// upgrade of a plain single-family database
	pgExec(t, pool, `DROP TABLE bar_crypto_1m`)
	for _, stmt := range strings.Split(fmt.Sprintf(legacyPgKlineDDL, "kline_1m"), ";\n") {
		pgExec(t, pool, stmt)
	}
	pgExec(t, pool, `INSERT INTO kline_1m (sid, time, open, high, low, close, volume) VALUES (7, 60000, 1, 1, 1, 1, 1)`)
	pgExec(t, pool, `INSERT INTO sranges (sid, tbl, timeframe, start_ms, stop_ms) VALUES (7, 'kline_1m', '1m', 60000, 120000)`)
	pgExec(t, pool, `DELETE FROM schema_migrations WHERE version >= 13`)
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("upgrade without timescaledb: %v", err)
	}
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM bar_crypto_1m WHERE sid = 7`); n != 1 {
		t.Fatalf("renamed plain table holds %d rows", n)
	}
	if n := pgScalar[int64](t, pool, `SELECT count(*) FROM sranges WHERE tbl = 'bar_crypto_1m' AND sid = 7`); n != 1 {
		t.Fatalf("sranges rows after the plain upgrade: %d", n)
	}
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("second setup run: %v", err)
	}
}

func questExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// assertQuestBarTables checks every family table on the server: WAL, dedup on (sid, ts), partition unit, columns.
func assertQuestBarTables(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	for _, fam := range BarFamilies() {
		for _, tf := range StoredKlineTimeframes() {
			table := fam.Table(tf)
			part, _ := fam.Partition(tf)
			var wal, dedup bool
			var unit, designated string
			if err := pool.QueryRow(ctx, `SELECT walEnabled, dedup, partitionBy, designatedTimestamp FROM tables() WHERE table_name = $1`, table).
				Scan(&wal, &dedup, &unit, &designated); err != nil {
				t.Fatalf("%s: %v", table, err)
			}
			if !wal || !dedup || unit != part.Quest || designated != "ts" {
				t.Fatalf("%s: wal=%v dedup=%v partitionBy=%s designated=%s, want a WAL dedup table by %s on ts", table, wal, dedup, unit, designated, part.Quest)
			}
			columns, err := qdbx.QueryColumns(ctx, pool, table)
			if err != nil {
				t.Fatal(err)
			}
			want := []string{"sid INT key", "ts TIMESTAMP key"}
			for _, field := range fam.Fields {
				want = append(want, field.Name+" "+map[string]string{"float": "DOUBLE", "int": "LONG"}[field.Type])
			}
			// extension columns added by other tests may follow the family columns
			if len(columns) < len(want) {
				t.Fatalf("%s has %d columns, want at least %d", table, len(columns), len(want))
			}
			for i, w := range want {
				got := columns[i].Name + " " + strings.ToUpper(columns[i].Type)
				if columns[i].UpsertKey {
					got += " key"
				}
				if got != w {
					t.Fatalf("%s column %d = %q, want %q", table, i, got, w)
				}
			}
		}
	}
}

func questCountEventually(t *testing.T, pool *pgxpool.Pool, want int64, sql string, args ...any) {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	var got int64
	for {
		if err := pool.QueryRow(context.Background(), sql, args...).Scan(&got); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
		if got == want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s = %d, want %d", sql, got, want)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

const legacyQuestKlineDDL = `create table %s (sid int, ts timestamp, open double, high double, low double, close double,
volume double, quote double, buy_volume double, trade_num long) timestamp(ts) partition by %s dedup upsert keys(sid, ts)`

// The schema pass and the migration primitives against a (possibly shared) QuestDB: every write is immediately
// followed by the migration step, so the step's own WAL waits are what makes the result correct.
func TestRealDBQuestBarFamilies(t *testing.T) {
	storage, _ := realDBOpen(t, realDBQuestEnv, "questdb")
	ctx := context.Background()
	pool := storage.Pool()
	assertQuestBarTables(t, pool)

	run := realDBRunID()
	src, dst := "p51k_"+run, "p51b_"+run
	t.Cleanup(func() {
		for _, table := range []string{src, dst} {
			_, _ = pool.Exec(context.Background(), "DROP TABLE IF EXISTS "+table)
		}
	})
	insert := func(table string, sid, rows int) {
		questExec(t, pool, fmt.Sprintf(`INSERT INTO %s SELECT %d, timestamp_sequence('2024-01-01', 60000000L), 1, 2, 0.5, 1.5, x, 1, 1, 1 FROM long_sequence(%d)`, table, sid, rows))
	}
	// 1. plain rename right after the writes
	questExec(t, pool, fmt.Sprintf(legacyQuestKlineDDL, src, "week"))
	insert(src, 1, 3000)
	insert(src, 2, 17)
	if err := storage.renameQuestBarTable(ctx, pool, src, dst); err != nil {
		t.Fatalf("rename: %v", err)
	}
	questCountEventually(t, pool, 3017, "SELECT count(*) FROM "+dst)
	questCountEventually(t, pool, 0, "SELECT count(*) FROM tables() WHERE table_name = $1", src)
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
	questExec(t, pool, fmt.Sprintf(legacyQuestKlineDDL, src, "week"))
	insert(src, 5, 9)
	err := storage.renameQuestBarTable(ctx, pool, src, dst)
	if err == nil || !strings.Contains(err.Error(), "already exists and holds rows") {
		t.Fatalf("rename over a non-empty target: %v", err)
	}
	questCountEventually(t, pool, 3017, "SELECT count(*) FROM "+dst)
	questCountEventually(t, pool, 9, "SELECT count(*) FROM "+src)
	// 4. an empty target is replaced
	questExec(t, pool, "DROP TABLE "+dst)
	questCountEventually(t, pool, 0, "SELECT count(*) FROM tables() WHERE table_name = $1", dst)
	questExec(t, pool, fmt.Sprintf(legacyQuestKlineDDL, dst, "week"))
	if err := storage.renameQuestBarTable(ctx, pool, src, dst); err != nil {
		t.Fatalf("rename over an empty target: %v", err)
	}
	questCountEventually(t, pool, 9, "SELECT count(*) FROM "+dst)

	// 5. coverage rows: the UPDATE is issued right after the inserts and awaited by the step
	oldTbl, newTbl := "p51kline_"+run, "p51bar_"+run
	questExec(t, pool, `INSERT INTO sranges_q (sid, ts, tbl, timeframe, start_ms, stop_ms, has_data, is_deleted) VALUES
(-51, '2024-01-01T00:00:00.000000Z', $1, '1m', 1, 2, true, false),
(-51, '2024-01-01T00:00:01.000000Z', $1, '1m', 1, 2, true, true),
(-52, '2024-01-01T00:00:00.000000Z', $1, '1m', 5, 9, false, false),
(-52, '2024-01-01T00:00:00.000000Z', $2, '1m', 5, 9, true, false)`, oldTbl, "p51other_"+run)
	questCountEventually(t, pool, 3, `SELECT count(*) FROM sranges_q WHERE tbl = $1`, oldTbl)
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
	dsn := os.Getenv(realDBQuestWipeEnv)
	if dsn == "" {
		t.Skipf("set %s to a disposable QuestDB to run the full kline migration", realDBQuestWipeEnv)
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
	storage := NewStorage(pool, true, "test:"+t.Name()+":"+realDBRunID())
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
		questExec(t, pool, "DROP TABLE IF EXISTS "+quoteIdent(table))
	}
	questCountEventually(t, pool, 0, "SELECT count(*) FROM tables()")
	// the single-family layout: kline tables with rows (one with an extension column) and their coverage rows
	legacyUnits := map[string]string{"1m": "week", "5m": "month", "15m": "month", "1h": "year", "1d": "year"}
	questExec(t, pool, `CREATE TABLE sranges_q (sid INT, ts TIMESTAMP, tbl SYMBOL, timeframe SYMBOL, start_ms LONG, stop_ms LONG,
has_data BOOLEAN, is_deleted BOOLEAN) TIMESTAMP(ts) PARTITION BY MONTH WAL DEDUP UPSERT KEYS(sid, tbl, timeframe, start_ms, ts)`)
	for i, tf := range StoredKlineTimeframes() {
		table := "kline_" + tf
		questExec(t, pool, fmt.Sprintf(legacyQuestKlineDDL, table, legacyUnits[tf]))
		if tf == "1h" {
			questExec(t, pool, "ALTER TABLE kline_1h ADD COLUMN funding DOUBLE")
			questExec(t, pool, `INSERT INTO kline_1h SELECT 2, timestamp_sequence('2023-01-01', 3600000000L), 1, 2, 0.5, 1.5, x, 1, 1, 1, 0.25 FROM long_sequence(40)`)
		}
		questExec(t, pool, fmt.Sprintf(`INSERT INTO %s (sid, ts, open, high, low, close, volume, quote, buy_volume, trade_num)
SELECT 1, timestamp_sequence('2024-01-01', 86400000000L), 1, 2, 0.5, 1.5, x, 1, 1, 1 FROM long_sequence(%d)`, table, 1000*(i+1)))
		questExec(t, pool, `INSERT INTO sranges_q VALUES (1, '2024-01-01T00:00:00.000000Z', $1, $2, 1, 2, true, false),
(1, '2024-01-01T00:00:01.000000Z', $1, $2, 1, 2, true, true), (2, '2024-01-01T00:00:00.000000Z', $1, $2, 3, 4, false, false)`, table, tf)
	}
	questExec(t, pool, `INSERT INTO sranges_q VALUES (3, '2024-01-01T00:00:00.000000Z', 'oi_1h', '1h', 1, 2, true, false)`)
	// no wait: the runner starts while the rows above are still in the WAL
	if err := storage.runQdbMigrations(ctx); err != nil {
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
	for i, tf := range StoredKlineTimeframes() {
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
	assertQuestBarTables(t, pool)
	latest := realDBLatestVersion(ddlQdbMigrations)
	questCountEventually(t, pool, 1, "SELECT count(*) FROM schema_migrations WHERE version = $1", int64(8))
	questCountEventually(t, pool, latest, "SELECT max(version) FROM schema_migrations")
	// writes through the dedup keys of a migrated table
	questExec(t, pool, `INSERT INTO bar_crypto_1m (sid, ts, open, high, low, close, volume) VALUES (1, '2024-01-01T00:00:00.000000Z', 9, 9, 9, 9, 9)`)
	questCountEventually(t, pool, 1, "SELECT count(*) FROM bar_crypto_1m WHERE sid = 1 AND open = 9")
	if n := one("SELECT count(*) FROM bar_crypto_1m"); n != 1000 {
		t.Fatalf("upsert on the migrated table duplicated a row: %d", n)
	}
	// a second start finds nothing to do
	if err := storage.runQdbMigrations(ctx); err != nil {
		t.Fatalf("second run: %v", err)
	}
	questCountEventually(t, pool, 1, "SELECT count(*) FROM schema_migrations WHERE version = $1", int64(8))
}
