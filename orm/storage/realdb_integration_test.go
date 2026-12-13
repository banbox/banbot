package storage

import (
	"context"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/jackc/pgx/v5"
)

func TestRealDBTimescaleSchema(t *testing.T) {
	storage, _ := RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	ctx := context.Background()
	pool := storage.Pool()
	var ext string
	if err := pool.QueryRow(ctx, `SELECT extversion FROM pg_extension WHERE extname = 'timescaledb'`).Scan(&ext); err != nil {
		t.Fatalf("timescaledb extension is not installed in the test database: %v", err)
	}
	for _, name := range []string{"instrument", "instrument_ver", "symbol_alias", "calendar_day", "calendar_cov"} {
		var found *string
		if err := pool.QueryRow(ctx, `SELECT to_regclass('public.' || $1)::text`, name).Scan(&found); err != nil || found == nil {
			t.Fatalf("table %s is missing after the migrations (err=%v)", name, err)
		}
	}
	var legacy *string
	if err := pool.QueryRow(ctx, `SELECT to_regclass('public.calendars')::text`).Scan(&legacy); err != nil || legacy != nil {
		t.Fatalf("calendars survived the migrations: %v err=%v", legacy, err)
	}
	rows, err := pool.Query(ctx, `SELECT hypertable_name::text FROM timescaledb_information.hypertables WHERE hypertable_schema = 'public' ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	hypertables, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil || len(hypertables) == 0 {
		t.Fatalf("no hypertable in the base schema: %v err=%v", hypertables, err)
	}
	t.Logf("timescaledb %s hypertables: %v", ext, hypertables)
	var version int64
	want := ormtest.RealDBLatestVersion(DdlPgMigrations)
	if err := pool.QueryRow(ctx, `SELECT max(version) FROM schema_migrations`).Scan(&version); err != nil || version != want {
		t.Fatalf("schema_migrations version = %d err=%v, want %d", version, err, want)
	}
	if err := runPgMigrations(ctx, pool); err != nil {
		t.Fatalf("second migration run: %v", err)
	}
}

// TestRealDBQuestBoundBooleans writes bound booleans through the production pool. QuestDB reads the "t" pgx
// sends for true in text format as false, so without questBoolCodec every bound true is stored as false.
func TestRealDBQuestBoundBooleans(t *testing.T) {
	storage, _ := RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	pool := storage.Pool()
	table := QuoteIdent("rdb" + ormtest.RealDBRunID() + "_bool")
	if _, err := pool.Exec(ctx, `CREATE TABLE `+table+` (ts TIMESTAMP, id INT, a BOOLEAN, b BOOLEAN) TIMESTAMP(ts) PARTITION BY YEAR BYPASS WAL`); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if _, err := pool.Exec(context.Background(), `DROP TABLE IF EXISTS `+table); err != nil {
			t.Errorf("drop %s: %v", table, err)
		}
	})
	yes := true
	var null *bool
	if _, err := pool.Exec(ctx, `INSERT INTO `+table+` (ts, id, a, b) VALUES ($1, 1, $2, $3), ($1, 2, $4, $5)`,
		time.Now().UTC(), true, false, &yes, null); err != nil {
		t.Fatal(err)
	}
	var a1, b1, a2, b2 bool
	if err := pool.QueryRow(ctx, `SELECT a, b FROM `+table+` WHERE id = 1`).Scan(&a1, &b1); err != nil {
		t.Fatal(err)
	}
	if err := pool.QueryRow(ctx, `SELECT a, b FROM `+table+` WHERE id = 2`).Scan(&a2, &b2); err != nil {
		t.Fatal(err)
	}
	if !a1 || b1 || !a2 || b2 {
		t.Fatalf("stored booleans = (%v,%v) (%v,%v), want (true,false) (true,false)", a1, b1, a2, b2)
	}
	var n int64
	if err := pool.QueryRow(ctx, `SELECT count() FROM `+table+` WHERE a = $1`, true).Scan(&n); err != nil || n != 2 {
		t.Fatalf("rows matching a bound true = %d err=%v, want 2", n, err)
	}
}

// TestRealDBQuestLegacyCatalogCarryOver runs the statements of migration version 6 that carry exsymbol_q over,
// on copies of the three tables named for this run, with rows of every legacy market type.
func TestRealDBQuestLegacyCatalogCarryOver(t *testing.T) {
	storage, _ := RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	pool := storage.Pool()
	prefix := "rdb" + ormtest.RealDBRunID() + "_"
	names := []string{"exsymbol_q", InstrumentTableQ, "symbol_alias_q"}
	rename := func(sql string) string {
		for _, name := range names {
			sql = strings.ReplaceAll(sql, name, prefix+name)
		}
		return sql
	}
	t.Cleanup(func() {
		for _, name := range names {
			if _, err := pool.Exec(context.Background(), `DROP TABLE IF EXISTS `+QuoteIdent(prefix+name)); err != nil {
				t.Errorf("drop %s: %v", prefix+name, err)
			}
		}
	})
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := pool.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
	}
	waitApplied := func(table string) {
		t.Helper()
		deadline := time.Now().Add(storage.Visibility().Read().Timeout)
		for {
			_, applied, suspended, err := QueryCompactWalFallback(ctx, pool, table)
			if err != nil || suspended {
				t.Fatalf("WAL of %s: suspended=%v err=%v", table, suspended, err)
			}
			if applied {
				return
			}
			if time.Now().After(deadline) {
				t.Fatalf("WAL of %s was not applied within %s", table, storage.Visibility().Read().Timeout)
			}
			time.Sleep(storage.Visibility().Read().Interval)
		}
	}

	// the legacy table as versions 3 and 4 left it
	var legacyDDL, section6 string
	for _, section := range strings.Split(DdlQdbMigrations, "-- version") {
		head, body, _ := strings.Cut(strings.TrimSpace(section), "\n")
		switch strings.TrimSpace(head) {
		case "3":
			for _, stmt := range SplitQuestDBStatements(body) {
				if strings.HasPrefix(stmt, "CREATE TABLE IF NOT EXISTS exsymbol_q") {
					legacyDDL = stmt
				}
			}
		case "6":
			section6 = body
		}
	}
	if legacyDDL == "" || section6 == "" {
		t.Fatal("migration file has no exsymbol_q table or no version 6")
	}
	exec(rename(legacyDDL))
	exec(rename(`ALTER TABLE exsymbol_q ADD COLUMN agg_rules STRING`))
	base := time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)
	type legacyRow struct {
		sid                               int32
		ts                                time.Time
		exchange, exgReal, market, symbol string
		combined                          bool
		listMs, delistMs                  int64
		deleted                           bool
		aggRules                          string
	}
	legacy := []legacyRow{
		{1, base, "binance", "", "spot", "BTC/USDT", false, 1000, 0, false, ""},
		{2, base, "binance", "", "linear", "BTC/USDT:USDT", false, 2000, 0, false, ""},
		{2, base.Add(time.Second), "binance", "", "linear", "BTC/USDT:USDT", false, 2000, 9000, false, `{"x":1}`},
		{3, base, "binance", "", "inverse", "BTC/USD:BTC", false, 0, 0, false, ""},
		{4, base, "binance", "", "option", "BTC/USDT:USDT-240329-60000-C", false, 0, 0, false, ""},
		{5, base, "china", "XSHG", "spot", "600000", true, 0, 0, false, ""},
		{6, base, "binance", "", "spot", "GONE/USDT", false, 0, 0, false, ""},
		{6, base.Add(time.Second), "binance", "", "spot", "GONE/USDT", false, 0, 0, true, ""},
	}
	for _, r := range legacy {
		var exgReal any // old writers left exg_real NULL when it equalled the exchange
		if r.exgReal != "" {
			exgReal = r.exgReal
		}
		exec(rename(`INSERT INTO exsymbol_q (sid, ts, exchange, exg_real, market, symbol, combined, list_ms, delist_ms, is_deleted, agg_rules)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`), r.sid, r.ts, r.exchange, exgReal, r.market, r.symbol, r.combined, r.listMs, r.delistMs, r.deleted, r.aggRules)
	}
	waitApplied(prefix + "exsymbol_q")
	var visible int64
	if err := pool.QueryRow(ctx, `SELECT count() FROM `+QuoteIdent(prefix+"exsymbol_q")).Scan(&visible); err != nil || visible != int64(len(legacy)) {
		t.Fatalf("legacy rows visible = %d err=%v, want %d", visible, err, len(legacy))
	}

	for _, stmt := range SplitQuestDBStatements(section6) {
		exec(rename(stmt))
	}
	waitApplied(prefix + InstrumentTableQ)
	waitApplied(prefix + "symbol_alias_q")

	type carried struct {
		Sid               int32
		Symbol, Scope     string
		Asset, Kind       string
		Inverse, Combined bool
		ListMs, DelistMs  int64
		AggRules          *string
		Deleted           bool
	}
	rows, err := pool.Query(ctx, fmt.Sprintf(`SELECT sid, symbol, scope, asset, kind, inverse, combined, list_ms, delist_ms, agg_rules,
coalesce(is_deleted, false) FROM (SELECT * FROM %s LATEST BY sid) ORDER BY sid`, QuoteIdent(prefix+InstrumentTableQ)))
	if err != nil {
		t.Fatal(err)
	}
	got, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (carried, error) {
		var c carried
		err := row.Scan(&c.Sid, &c.Symbol, &c.Scope, &c.Asset, &c.Kind, &c.Inverse, &c.Combined, &c.ListMs, &c.DelistMs, &c.AggRules, &c.Deleted)
		return c, err
	})
	if err != nil {
		t.Fatal(err)
	}
	for i := range got { // an empty and a NULL agg_rules are the same fact
		if got[i].AggRules != nil && *got[i].AggRules == "" {
			got[i].AggRules = nil
		}
	}
	agg := `{"x":1}`
	want := []carried{
		{1, "BTC/USDT", "binance", "crypto", orm.KindSpot, false, false, 1000, 0, nil, false},
		{2, "BTC/USDT:USDT", "binance", "crypto", orm.KindPerp, false, false, 2000, 9000, &agg, false},
		{3, "BTC/USD:BTC", "binance", "crypto", orm.KindPerp, true, false, 0, 0, nil, false},
		{4, "BTC/USDT:USDT-240329-60000-C", "binance", "crypto", orm.KindOption, false, false, 0, 0, nil, false},
		{5, "600000", "XSHG", "crypto", orm.KindSpot, false, true, 0, 0, nil, false},
		{6, "GONE/USDT", "binance", "crypto", orm.KindSpot, false, false, 0, 0, nil, true},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("carried instruments\n got  %+v\n want %+v", got, want)
	}
	var versions int64
	if err := pool.QueryRow(ctx, `SELECT count() FROM `+QuoteIdent(prefix+InstrumentTableQ)).Scan(&versions); err != nil || versions != int64(len(legacy)) {
		t.Fatalf("carried versions = %d err=%v, want every legacy version (%d)", versions, err, len(legacy))
	}
	// one alias per live legacy symbol, under the venue it was stored for
	rows, err = pool.Query(ctx, fmt.Sprintf(`SELECT sid, source, raw_id, start_ms, end_ms FROM %s ORDER BY sid`, QuoteIdent(prefix+"symbol_alias_q")))
	if err != nil {
		t.Fatal(err)
	}
	gotAliases, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (orm.SymbolAlias, error) {
		var a orm.SymbolAlias
		var end *int64
		err := row.Scan(&a.Sid, &a.Source, &a.RawID, &a.StartMs, &end)
		if end != nil {
			a.EndMs = *end
		}
		return a, err
	})
	wantAliases := []orm.SymbolAlias{
		{Sid: 1, Source: "binance", RawID: "BTC/USDT"},
		{Sid: 2, Source: "binance", RawID: "BTC/USDT:USDT"},
		{Sid: 3, Source: "binance", RawID: "BTC/USD:BTC"},
		{Sid: 4, Source: "binance", RawID: "BTC/USDT:USDT-240329-60000-C"},
		{Sid: 5, Source: "china", RawID: "600000"},
	}
	if err != nil || !reflect.DeepEqual(gotAliases, wantAliases) {
		t.Fatalf("carried aliases\n got  %+v\n want %+v\n err=%v", gotAliases, wantAliases, err)
	}
}
