package storage

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/jackc/pgx/v5/pgconn"
)

func TestBarTableDDLPerFamily(t *testing.T) {
	if len(orm.BarFamilies()) != len(ormtest.BarSchemaWant) {
		t.Fatalf("families = %d, schema expectations = %d", len(orm.BarFamilies()), len(ormtest.BarSchemaWant))
	}
	for _, fam := range orm.BarFamilies() {
		want, ok := ormtest.BarSchemaWant[fam.Name]
		if !ok {
			t.Fatalf("family %s has no schema expectation", fam.Name)
		}
		for _, tf := range orm.StoredKlineTimeframes() {
			table := "bar_" + fam.Name + "_" + tf
			part := want.Parts[tf]
			unit, chunkDays, compressDays := part[0].(string), int64(part[1].(int)), int64(part[2].(int))

			quest, err := questBarTableDDL(fam, tf)
			if err != nil {
				t.Fatal(err)
			}
			wantQuest := "create table if not exists " + table + " (\n  sid int,\n  ts timestamp,\n  " +
				strings.Join(want.Quest, ",\n  ") + "\n) timestamp(ts) partition by " + unit + " WAL dedup upsert keys(sid, ts)"
			if quest != wantQuest {
				t.Fatalf("questdb DDL of %s:\n%s\nwant:\n%s", table, quest, wantQuest)
			}
			if got, ok := barTablePartition(table); !ok || got != unit {
				t.Fatalf("barTablePartition(%s) = %q %v, want %s", table, got, ok, unit)
			}

			pg, err := PgBarTableDDL(fam, tf)
			if err != nil {
				t.Fatal(err)
			}
			wantPg := []string{
				`CREATE TABLE IF NOT EXISTS public."` + table + `" (` + "\n  sid int4 NOT NULL,\n  time int8 NOT NULL,\n  " +
					strings.Join(want.Pg, ",\n  ") + ",\n  CONSTRAINT \"" + table + `_sid_time_pkey" UNIQUE (sid, time)` + "\n)",
				`CREATE INDEX IF NOT EXISTS "` + table + `_sid_idx" ON public."` + table + `" USING btree (sid)`,
			}
			if len(pg) != 2 || pg[0] != wantPg[0] || pg[1] != wantPg[1] {
				t.Fatalf("postgres DDL of %s:\n%s\nwant:\n%s", table, strings.Join(pg, "\n"), strings.Join(wantPg, "\n"))
			}
			hyper, err := pgBarHypertableSQL(fam, tf)
			wantHyper := "SELECT create_hypertable('public." + table + "', by_range('time', " + Itoa(chunkDays*86400000) + "), if_not_exists => TRUE, migrate_data => TRUE)"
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
	if len(compressionPolicies) != len(orm.StoredBarTables()) {
		t.Fatalf("compression policies = %d, bar tables = %d", len(compressionPolicies), len(orm.StoredBarTables()))
	}
	if _, ok := barTablePartition("kline_1m"); ok {
		t.Fatal("a table outside the families has a bar partition")
	}
	if _, err := questBarTableDDL(orm.BarFamilies()[0], "4h"); err == nil {
		t.Fatal("a timeframe that is not stored got a table")
	}
}

func TestEnsureQuestBarTablesCreatesEveryFamilyTable(t *testing.T) {
	var created []string
	db := &ormtest.RewriteExecStub{ExecX: func(_ context.Context, sql string, _ ...any) (pgconn.CommandTag, error) {
		name, _, _ := strings.Cut(strings.TrimPrefix(sql, "create table if not exists "), " ")
		created = append(created, name)
		return pgconn.CommandTag{}, nil
	}}
	if err := ensureQuestBarTables(context.Background(), db); err != nil {
		t.Fatal(err)
	}
	if strings.Join(created, ",") != strings.Join(orm.StoredBarTables(), ",") {
		t.Fatalf("created %v, want %v", created, orm.StoredBarTables())
	}
	// the static migration file no longer declares a bar table: the unfinished-bar table keeps its name
	lower := strings.ToLower(DdlQdbMigrations)
	for _, tf := range orm.StoredKlineTimeframes() {
		if strings.Contains(lower, "create table if not exists kline_"+tf+" ") || strings.Contains(lower, "create table if not exists bar_") {
			t.Fatalf("qdb_migrations.sql still declares a bar table of %s", tf)
		}
	}
	if !strings.Contains(lower, "create table if not exists kline_un_q") {
		t.Fatal("the unfinished-bar table left qdb_migrations.sql")
	}
	if strings.Contains(strings.ToLower(DdlPgSchema), "create extension") {
		t.Fatal("pg_schema.sql must not require the timescaledb extension")
	}
}
