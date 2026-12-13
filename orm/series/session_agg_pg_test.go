package series

import (
	"context"
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

// TestSessionAggregationPostgresIntegration runs the stored aggregation chain of a session-calendar instrument
// (1m -> 5m -> 15m -> 1h, bucketed by the calendar in Go) and of a round-the-clock instrument (SQL time_bucket)
// against a real PostgreSQL:
//
//	BANBOT_TEST_INTEGRATION=1 BANBOT_TEST_PG_URL='postgres:///postgres?host=/tmp' go test -run TestSessionAggregationPostgresIntegration ./orm/
//
// Everything happens in one transaction inside a schema created for the test and is rolled back.
func TestSessionAggregationPostgresIntegration(t *testing.T) {
	testutil.RequireIntegration(t)
	url := os.Getenv("BANBOT_TEST_PG_URL")
	if url == "" {
		t.Skip("set BANBOT_TEST_PG_URL to run the PostgreSQL session aggregation test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer conn.Close(context.Background())
	tx, err := conn.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := tx.Rollback(context.Background()); err != nil {
			t.Errorf("rollback: %v", err)
		}
	}()
	exec := func(sql string) {
		t.Helper()
		if _, err := tx.Exec(ctx, sql); err != nil {
			t.Fatalf("%v\n%s", err, sql)
		}
	}
	schema := fmt.Sprintf("banbot_p4_test_%d", time.Now().UnixNano())
	exec(`CREATE SCHEMA ` + schema)
	exec(`SET LOCAL search_path TO ` + schema + `, public`)
	// The bar tables of every family, from the production DDL, inside the test schema.
	for _, fam := range orm.BarFamilies() {
		for _, tf := range orm.StoredKlineTimeframes() {
			stmts, ddlErr := storage.PgBarTableDDL(fam, tf)
			if ddlErr != nil {
				t.Fatal(ddlErr)
			}
			for _, stmt := range stmts {
				exec(strings.ReplaceAll(stmt, "public.", ""))
			}
		}
	}
	exec(`CREATE TABLE sranges (sid int4 NOT NULL, tbl text NOT NULL, timeframe varchar(5) NOT NULL, start_ms int8 NOT NULL,
stop_ms int8 NOT NULL, has_data boolean NOT NULL DEFAULT true, UNIQUE (sid, tbl, timeframe, start_ms))`)
	exec(`CREATE TABLE instrument (sid int4 NOT NULL PRIMARY KEY, delist_ms int8 NOT NULL DEFAULT 0)`)
	exec(`INSERT INTO instrument (sid) VALUES (1), (2)`)

	const tz = "Asia/Shanghai"
	at := func(text string) int64 { return ormtest.TestCalMS(t, tz, text) }
	cal := ormtest.TestAShareCalendar(t, 20240101, 20241231, 20240404, 20240405)
	catalog := ormCatalog.NewCatalog()
	stock := catalogtest.TestBindCalendar(catalog, &orm.Instrument{ID: 1, Scope: "XSHG", Kind: orm.KindSpot, Symbol: "600000", Base: "600000", Quote: "CNY"}, "XSHG", cal)
	coin := &orm.Instrument{ID: 2, Scope: "test", Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	catalog.Cache(coin)
	q := ormCatalog.On(storagetest.TestQueries(t, tx, false)).WithSeriesCatalog(catalog)

	// Wednesday 04-03 and, after the holiday and the weekend, Monday 04-08; ten minutes of 04-03 are missing.
	start, end := at("2024-04-03 00:00"), at("2024-04-09 00:00")
	holeStart, holeStop := at("2024-04-03 10:00"), at("2024-04-03 10:10")
	var rows []*orm.DataSeries
	for _, bar := range ormtest.TestCalBars(cal, ormtest.TestMinMS, start, end) {
		if bar.Time < holeStart || bar.Time >= holeStop {
			rows = append(rows, KLinesToSeries(stock, "1m", []*banexg.Kline{bar}, nil, false, true)...)
		}
	}
	if len(rows) != 2*240-10 {
		t.Fatalf("%d source bars", len(rows))
	}
	if _, err := On(q).insertOHLCVRowsLocked(ctx, stock.BarFamily(), "1m", rows); err != nil {
		t.Fatal(err)
	}
	if err := On(q).RepairKlineRangeFromPhysical(ctx, stock.ID, "1m", start, cal.Bind(ormtest.TestMinMS).Next(rows[len(rows)-1].TimeMS)); err != nil {
		t.Fatal(err)
	}
	if err := On(q).UpdateBigHyper(ctx, stock, "1m", rows[0].TimeMS, rows[len(rows)-1].EndMS); err != nil {
		t.Fatal(err)
	}
	type bar struct {
		time   int64
		volume float64
	}
	read := func(tf string, sid int32) []bar {
		t.Helper()
		res, err := tx.Query(ctx, fmt.Sprintf(`SELECT "time", volume FROM %s WHERE sid = $1 ORDER BY "time"`, On(q).BarTable(sid, tf)), sid)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Close()
		var out []bar
		for res.Next() {
			var b bar
			if err := res.Scan(&b.time, &b.volume); err != nil {
				t.Fatal(err)
			}
			out = append(out, b)
		}
		return out
	}
	show := func(ms int64) string {
		return time.UnixMilli(ms).In(time.FixedZone("CST", 8*3600)).Format("01-02 15:04")
	}
	hourly := read("1h", stock.ID)
	wantHourly := []bar{
		{at("2024-04-03 09:30"), 50}, {at("2024-04-03 10:30"), 60}, {at("2024-04-03 13:00"), 60}, {at("2024-04-03 14:00"), 60},
		{at("2024-04-08 09:30"), 60}, {at("2024-04-08 10:30"), 60}, {at("2024-04-08 13:00"), 60}, {at("2024-04-08 14:00"), 60},
	}
	if len(hourly) != len(wantHourly) {
		t.Fatalf("%d hourly bars stored, want %d: %+v", len(hourly), len(wantHourly), hourly)
	}
	for i, got := range hourly {
		if got != wantHourly[i] {
			t.Errorf("hourly bar %d = %s vol %v, want %s vol %v", i, show(got.time), got.volume, show(wantHourly[i].time), wantHourly[i].volume)
		}
	}
	if n := len(read("5m", stock.ID)); n != 2*48-2 {
		t.Errorf("%d 5m bars stored, want %d (two buckets are empty)", n, 2*48-2)
	}
	if n := len(read("15m", stock.ID)); n != 2*16 {
		t.Errorf("%d 15m bars stored, want 32", n)
	}
	if n := len(read("1d", stock.ID)); n != 0 {
		t.Errorf("%d daily bars were aggregated: daily bars of a session calendar are downloaded", n)
	}
	// Coverage: the 1m range has the in-session hole only; the break, the night, the holiday and the weekend
	// are covered. The 1h range is one contiguous range to the next expected bar.
	ranges := func(tf string) [][3]int64 {
		t.Helper()
		res, err := tx.Query(ctx, `SELECT start_ms, stop_ms, has_data::int FROM sranges WHERE sid = $1 AND timeframe = $2 ORDER BY start_ms`, stock.ID, tf)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Close()
		var out [][3]int64
		for res.Next() {
			var r [3]int64
			if err := res.Scan(&r[0], &r[1], &r[2]); err != nil {
				t.Fatal(err)
			}
			out = append(out, r)
		}
		return out
	}
	nextMinute := at("2024-04-09 09:30")
	want1m := [][3]int64{{start, holeStart, 1}, {holeStart, holeStop, 0}, {holeStop, nextMinute, 1}}
	if got := ranges("1m"); fmt.Sprint(got) != fmt.Sprint(want1m) {
		t.Errorf("1m ranges = %v, want %v", got, want1m)
	}
	want1h := [][3]int64{{at("2024-04-03 09:30"), at("2024-04-09 09:30"), 1}}
	if got := ranges("1h"); fmt.Sprint(got) != fmt.Sprint(want1h) {
		t.Errorf("1h ranges = %v, want %v", got, want1h)
	}

	// Round the clock: the SQL path, epoch buckets.
	base := int64(1_712_102_400_000) // 2024-04-03 00:00 UTC
	var coinRows []*orm.DataSeries
	for _, k := range ormtest.TestCalBars(nil, ormtest.TestMinMS, base, base+2*ormtest.TestHourMS) {
		coinRows = append(coinRows, KLinesToSeries(coin, "1m", []*banexg.Kline{k}, nil, false, true)...)
	}
	if _, err := On(q).insertOHLCVRowsLocked(ctx, coin.BarFamily(), "1m", coinRows); err != nil {
		t.Fatal(err)
	}
	if err := On(q).UpdateBigHyper(ctx, coin, "1m", base, base+2*ormtest.TestHourMS); err != nil {
		t.Fatal(err)
	}
	if got := read("5m", coin.ID); len(got) != 24 || got[0].time != base || got[0].volume != 5 {
		t.Errorf("round-the-clock 5m bars = %d %+v", len(got), got[:min(len(got), 2)])
	}
	if got := read("15m", coin.ID); len(got) != 8 || got[1].time != base+15*ormtest.TestMinMS || got[1].volume != 15 {
		t.Errorf("round-the-clock 15m bars = %d", len(got))
	}
	if got := read("1h", coin.ID); len(got) != 0 {
		t.Errorf("round-the-clock 1h bars are downloaded, %d were aggregated", len(got))
	}
}
