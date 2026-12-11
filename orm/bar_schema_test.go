package orm

import (
	"context"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5/pgconn"
)

// barSchemaWant is the expected physical shape of every family table: the columns after (sid, ts|time) with
// their QuestDB type and PostgreSQL definition, and per stored timeframe the QuestDB partition unit, the
// TimescaleDB chunk interval and the compression delay in days.
var barSchemaWant = map[string]struct {
	quest []string
	pg    []string
	parts map[string][3]any
}{
	BarFamilyCrypto: {
		quest: []string{"open double", "high double", "low double", "close double", "volume double", "quote double", "buy_volume double", "trade_num long"},
		pg: []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`,
			`"quote" float8 NOT NULL DEFAULT 0`, `"buy_volume" float8 NOT NULL DEFAULT 0`, `"trade_num" int8 NOT NULL DEFAULT 0`},
		parts: map[string][3]any{"1m": {"WEEK", 60, 60}, "5m": {"MONTH", 90, 60}, "15m": {"MONTH", 365, 90}, "1h": {"YEAR", 730, 180}, "1d": {"YEAR", 1095, 1095}},
	},
	BarFamilyStock: {
		quest: []string{"open double", "high double", "low double", "close double", "volume double", "amount double", "pre_close double", "limit_up double", "limit_down double"},
		pg: []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`,
			`"amount" float8`, `"pre_close" float8`, `"limit_up" float8`, `"limit_down" float8`},
		parts: map[string][3]any{"1m": {"WEEK", 30, 60}, "5m": {"MONTH", 90, 60}, "15m": {"MONTH", 365, 90}, "1h": {"YEAR", 730, 180}, "1d": {"YEAR", 1095, 1095}},
	},
	BarFamilyFuture: {
		quest: []string{"open double", "high double", "low double", "close double", "volume double", "amount double", "oi double", "settle double", "pre_settle double"},
		pg: []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`,
			`"amount" float8`, `"oi" float8`, `"settle" float8`, `"pre_settle" float8`},
		parts: map[string][3]any{"1m": {"MONTH", 90, 60}, "5m": {"MONTH", 365, 60}, "15m": {"YEAR", 730, 90}, "1h": {"YEAR", 1095, 180}, "1d": {"YEAR", 3650, 1095}},
	},
	BarFamilyBond: {
		quest: []string{"open double", "high double", "low double", "close double", "volume double", "amount double", "pre_close double", "limit_up double", "limit_down double", "yield double", "accrued double"},
		pg: []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`,
			`"amount" float8`, `"pre_close" float8`, `"limit_up" float8`, `"limit_down" float8`, `"yield" float8`, `"accrued" float8`},
		parts: map[string][3]any{"1m": {"MONTH", 90, 60}, "5m": {"YEAR", 365, 60}, "15m": {"YEAR", 730, 90}, "1h": {"YEAR", 1095, 180}, "1d": {"YEAR", 3650, 1095}},
	},
	BarFamilyFX: {
		quest: []string{"open double", "high double", "low double", "close double", "volume double"},
		pg:    []string{`"open" float8 NOT NULL`, `"high" float8 NOT NULL`, `"low" float8 NOT NULL`, `"close" float8 NOT NULL`, `"volume" float8 NOT NULL`},
		parts: map[string][3]any{"1m": {"MONTH", 90, 60}, "5m": {"YEAR", 365, 60}, "15m": {"YEAR", 730, 90}, "1h": {"YEAR", 1095, 180}, "1d": {"YEAR", 3650, 1095}},
	},
}

func TestBarTableDDLPerFamily(t *testing.T) {
	if len(BarFamilies()) != len(barSchemaWant) {
		t.Fatalf("families = %d, schema expectations = %d", len(BarFamilies()), len(barSchemaWant))
	}
	for _, fam := range BarFamilies() {
		want, ok := barSchemaWant[fam.Name]
		if !ok {
			t.Fatalf("family %s has no schema expectation", fam.Name)
		}
		for _, tf := range StoredKlineTimeframes() {
			table := "bar_" + fam.Name + "_" + tf
			part := want.parts[tf]
			unit, chunkDays, compressDays := part[0].(string), int64(part[1].(int)), int64(part[2].(int))

			quest, err := questBarTableDDL(fam, tf)
			if err != nil {
				t.Fatal(err)
			}
			wantQuest := "create table if not exists " + table + " (\n  sid int,\n  ts timestamp,\n  " +
				strings.Join(want.quest, ",\n  ") + "\n) timestamp(ts) partition by " + unit + " WAL dedup upsert keys(sid, ts)"
			if quest != wantQuest {
				t.Fatalf("questdb DDL of %s:\n%s\nwant:\n%s", table, quest, wantQuest)
			}
			if got, ok := barTablePartition(table); !ok || got != unit {
				t.Fatalf("barTablePartition(%s) = %q %v, want %s", table, got, ok, unit)
			}

			pg, err := pgBarTableDDL(fam, tf)
			if err != nil {
				t.Fatal(err)
			}
			wantPg := []string{
				`CREATE TABLE IF NOT EXISTS public."` + table + `" (` + "\n  sid int4 NOT NULL,\n  time int8 NOT NULL,\n  " +
					strings.Join(want.pg, ",\n  ") + ",\n  CONSTRAINT \"" + table + `_sid_time_pkey" UNIQUE (sid, time)` + "\n)",
				`CREATE INDEX IF NOT EXISTS "` + table + `_sid_idx" ON public."` + table + `" USING btree (sid)`,
			}
			if len(pg) != 2 || pg[0] != wantPg[0] || pg[1] != wantPg[1] {
				t.Fatalf("postgres DDL of %s:\n%s\nwant:\n%s", table, strings.Join(pg, "\n"), strings.Join(wantPg, "\n"))
			}
			hyper, err := pgBarHypertableSQL(fam, tf)
			wantHyper := "SELECT create_hypertable('public." + table + "', by_range('time', " + itoa(chunkDays*86400000) + "), if_not_exists => TRUE, migrate_data => TRUE)"
			if err != nil || hyper != wantHyper {
				t.Fatalf("hypertable SQL of %s = %q err=%v, want %q", table, hyper, err, wantHyper)
			}
			found := false
			for _, policy := range compressionPolicies {
				if policy.table == table {
					found = true
					if policy.compressAfter != compressDays*86400000 {
						t.Fatalf("compression delay of %s = %d ms, want %d days", table, policy.compressAfter, compressDays)
					}
				}
			}
			if !found {
				t.Fatalf("no compression policy for %s", table)
			}
		}
	}
	if len(compressionPolicies) != len(StoredBarTables()) {
		t.Fatalf("compression policies = %d, bar tables = %d", len(compressionPolicies), len(StoredBarTables()))
	}
	if _, ok := barTablePartition("kline_1m"); ok {
		t.Fatal("a table outside the families has a bar partition")
	}
	if _, err := questBarTableDDL(BarFamilies()[0], "4h"); err == nil {
		t.Fatal("a timeframe that is not stored got a table")
	}
}

func TestEnsureQuestBarTablesCreatesEveryFamilyTable(t *testing.T) {
	var created []string
	db := &rewriteExecStub{exec: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
		name, _, _ := strings.Cut(strings.TrimPrefix(sql, "create table if not exists "), " ")
		created = append(created, name)
		return pgconn.CommandTag{}, nil
	}}
	if err := ensureQuestBarTables(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if strings.Join(created, ",") != strings.Join(StoredBarTables(), ",") {
		t.Fatalf("created %v, want %v", created, StoredBarTables())
	}
	// the static migration file no longer declares a bar table: the unfinished-bar table keeps its name
	lower := strings.ToLower(ddlQdbMigrations)
	for _, tf := range StoredKlineTimeframes() {
		if strings.Contains(lower, "create table if not exists kline_"+tf+" ") || strings.Contains(lower, "create table if not exists bar_") {
			t.Fatalf("qdb_migrations.sql still declares a bar table of %s", tf)
		}
	}
	if !strings.Contains(lower, "create table if not exists kline_un_q") {
		t.Fatal("the unfinished-bar table left qdb_migrations.sql")
	}
	if strings.Contains(strings.ToLower(ddlPgSchema), "create extension") {
		t.Fatal("pg_schema.sql must not require the timescaledb extension")
	}
}
