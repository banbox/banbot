package ormtest

import (
	"context"
	"fmt"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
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
const RealDBQuestWipeEnv = "BANBOT_TEST_QDB_WIPE_URL"

// realPgPrivateDB creates a database of its own on the server of BANBOT_TEST_PG_URL and drops it afterwards.
func RealPgPrivateDB(t *testing.T) *pgxpool.Pool {
	t.Helper()
	testutil.RequireIntegration(t)
	base := os.Getenv(RealDBPgEnv)
	if base == "" {
		t.Skipf("set %s to run this test against a real TimescaleDB", RealDBPgEnv)
	}
	ctx := context.Background()
	admin, err := pgx.Connect(ctx, base)
	if err != nil {
		t.Fatalf("connect %s: %v", RealDBPgEnv, err)
	}
	name := "banbot_bar_" + RealDBRunID()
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

func PgScalar[T any](t *testing.T, pool *pgxpool.Pool, sql string, args ...any) T {
	t.Helper()
	var out T
	if err := pool.QueryRow(context.Background(), sql, args...).Scan(&out); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	return out
}

func PgExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// assertPgBarColumns checks the columns of every family table against the registry: type and nullability.
func AssertPgBarColumns(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	for _, fam := range orm.BarFamilies() {
		for _, tf := range orm.StoredKlineTimeframes() {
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
			if n := PgScalar[int64](t, pool, `SELECT count(*) FROM pg_constraint WHERE conname = $1 AND contype = 'u'`, table+"_sid_time_pkey"); n != 1 {
				t.Fatalf("%s has %d unique (sid, time) constraints", table, n)
			}
		}
	}
}

const LegacyPgKlineDDL = `CREATE TABLE public.%[1]s (
    sid int4 NOT NULL, time int8 NOT NULL, open float8 NOT NULL, high float8 NOT NULL, low float8 NOT NULL,
    close float8 NOT NULL, volume float8 NOT NULL, quote float8 NOT NULL DEFAULT 0,
    buy_volume float8 NOT NULL DEFAULT 0, trade_num int8 NOT NULL DEFAULT 0,
    CONSTRAINT %[1]s_sid_time_pkey UNIQUE (sid, time));
CREATE INDEX %[1]s_sid_idx ON public.%[1]s USING btree (sid)`

func QuestExec(t *testing.T, pool *pgxpool.Pool, sql string, args ...any) {
	t.Helper()
	if _, err := pool.Exec(context.Background(), sql, args...); err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
}

// assertQuestBarTables checks every family table on the server: WAL, dedup on (sid, ts), partition unit, columns.
func AssertQuestBarTables(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	ctx := context.Background()
	for _, fam := range orm.BarFamilies() {
		for _, tf := range orm.StoredKlineTimeframes() {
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

func QuestCountEventually(t *testing.T, pool *pgxpool.Pool, want int64, sql string, args ...any) {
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

const LegacyQuestKlineDDL = `create table %s (sid int, ts timestamp, open double, high double, low double, close double,
volume double, quote double, buy_volume double, trade_num long) timestamp(ts) partition by %s dedup upsert keys(sid, ts)`
