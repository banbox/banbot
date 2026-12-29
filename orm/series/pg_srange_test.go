package series

import (
	"context"
	"reflect"
	"testing"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog/catalogtest"
	"github.com/banbox/banbot/orm/ormtest"
)

func TestUpdateSRangesPgMergesOverhangsWithWindow(t *testing.T) {
	testutil.RequireIntegration(t)
	catalogtest.OpenIntegrationPg(t)

	const (
		tbl = "bar_crypto_1h"
		tf  = "1h"
	)
	sid := testutil.UniqueSID(1_000_000)
	ctx := context.Background()
	q, conn, err := catalogtest.IntegrationConn(ctx)
	if err != nil {
		t.Fatalf("Conn fail: %v", err)
	}
	defer conn.Release()

	if _, err_ := q.DB.Exec(ctx, `DELETE FROM sranges WHERE sid = $1 AND tbl = $2 AND timeframe = $3`, sid, tbl, tf); err_ != nil {
		t.Fatalf("cleanup fail: %v", err_)
	}

	mustUpdate := func(startMs, stopMs int64) {
		t.Helper()
		if err_ := On(q).UpdateSRanges(ctx, sid, tbl, tf, startMs, stopMs, true); err_ != nil {
			t.Fatalf("UpdateSRanges(%d,%d) fail: %v", startMs, stopMs, err_)
		}
	}
	listRanges := func() []ormtest.SrangeSnapshot {
		t.Helper()
		rows, err_ := On(q).ListSRanges(ctx, sid, tbl, tf, 0, 1<<62)
		if err_ != nil {
			t.Fatalf("ListSRanges fail: %v", err_)
		}
		out := make([]ormtest.SrangeSnapshot, 0, len(rows))
		for _, row := range rows {
			out = append(out, ormtest.SrangeSnapshot{StartMs: row.StartMs, StopMs: row.StopMs, HasData: row.HasData})
		}
		return out
	}

	mustUpdate(100, 200)
	mustUpdate(150, 200)
	if got, want := listRanges(), []ormtest.SrangeSnapshot{{StartMs: 100, StopMs: 200, HasData: true}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected nested-update ranges\nwant=%+v\ngot =%+v", want, got)
	}
	if start, stop := On(q).getKlineRangePg(ctx, sid, tbl, tf); start != 100 || stop != 200 {
		t.Fatalf("unexpected first kline range: start=%d stop=%d", start, stop)
	}

	mustUpdate(200, 320)
	if got, want := listRanges(), []ormtest.SrangeSnapshot{{StartMs: 100, StopMs: 320, HasData: true}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("unexpected adjacent-extension ranges\nwant=%+v\ngot =%+v", want, got)
	}
	if start, stop := On(q).getKlineRangePg(ctx, sid, tbl, tf); start != 100 || stop != 320 {
		t.Fatalf("unexpected extended kline range: start=%d stop=%d", start, stop)
	}
}

func TestRefreshAggPgRemovesIncompleteStaleBucket(t *testing.T) {
	testutil.RequireIntegration(t)
	catalogtest.OpenIntegrationPg(t)

	const base = int64(1_700_000_100_000)
	sid := testutil.UniqueSID(2_000_000)
	ctx := context.Background()
	q, conn, err := catalogtest.IntegrationConn(ctx)
	if err != nil {
		t.Fatalf("Conn fail: %v", err)
	}
	defer conn.Release()
	// One statement per Exec: pgx rejects a multi-statement string that carries bind parameters, which made
	// this cleanup a silent no-op.
	cleanup := func() {
		for _, table := range []string{"bar_crypto_1m", "bar_crypto_5m"} {
			if _, execErr := q.DB.Exec(ctx, `DELETE FROM `+table+` WHERE sid = $1`, sid); execErr != nil {
				t.Errorf("cleanup %s: %v", table, execErr)
			}
		}
	}
	cleanup()
	defer cleanup()

	// The query handle has no bound exchange adapter, so the alignment offset is 0.

	if _, execErr := q.DB.Exec(ctx, `
INSERT INTO bar_crypto_5m (sid, time, open, high, low, close, volume, quote, buy_volume, trade_num)
VALUES ($1, $2, 1, 1, 1, 1, 1, 1, 1, 1)`, sid, base); execErr != nil {
		t.Fatal(execErr)
	}
	for index := int64(0); index < 4; index++ {
		if _, execErr := q.DB.Exec(ctx, `
INSERT INTO bar_crypto_1m (sid, time, open, high, low, close, volume, quote, buy_volume, trade_num)
VALUES ($1, $2, 1, 1, 1, 1, 1, 1, 1, 1)`, sid, base+index*60_000); execErr != nil {
			t.Fatal(execErr)
		}
	}
	agg := orm.NewKlineAgg("5m", "1m", "", "", "", "", "")
	if _, _, err = On(q).refreshAggPg(ctx, orm.BarFamilyByName(orm.BarFamilyCrypto), agg, sid, base, base+300_000, ""); err != nil {
		t.Fatal(err)
	}
	var volume float64
	if scanErr := q.DB.QueryRow(ctx, `SELECT volume FROM bar_crypto_5m WHERE sid = $1 AND time = $2`, sid, base).Scan(&volume); scanErr != nil {
		t.Fatal(scanErr)
	}
	if volume != 4 {
		t.Fatalf("bucket with a missing minute has volume %v, want the four stored ones", volume)
	}
	if _, execErr := q.DB.Exec(ctx, `
INSERT INTO bar_crypto_1m (sid, time, open, high, low, close, volume, quote, buy_volume, trade_num)
VALUES ($1, $2, 1, 1, 1, 1, 1, 1, 1, 1)`, sid, base+240_000); execErr != nil {
		t.Fatal(execErr)
	}
	if _, _, err = On(q).refreshAggPg(ctx, orm.BarFamilyByName(orm.BarFamilyCrypto), agg, sid, base, base+300_000, ""); err != nil {
		t.Fatal(err)
	}
	if scanErr := q.DB.QueryRow(ctx, `SELECT volume FROM bar_crypto_5m WHERE sid = $1 AND time = $2`, sid, base).Scan(&volume); scanErr != nil {
		t.Fatal(scanErr)
	}
	if volume != 5 {
		t.Fatalf("complete source bucket was not rebuilt, volume %v", volume)
	}
}

// FindSRanges backs the Web UI gap list; it must run on TimescaleDB, which has no LATEST BY, and page with
// bound OFFSET/LIMIT arguments.
func TestFindSRangesPgPagesGaps(t *testing.T) {
	testutil.RequireIntegration(t)
	catalogtest.OpenIntegrationPg(t)

	const (
		tbl = "bar_crypto_1h"
		tf  = "1h"
	)
	sid := testutil.UniqueSID(1_100_000)
	ctx := context.Background()
	q, conn, err := catalogtest.IntegrationConn(ctx)
	if err != nil {
		t.Fatalf("Conn fail: %v", err)
	}
	defer conn.Release()
	if _, err_ := q.DB.Exec(ctx, `DELETE FROM sranges WHERE sid = $1`, sid); err_ != nil {
		t.Fatalf("cleanup fail: %v", err_)
	}
	for _, start := range []int64{100, 300, 500} {
		if err_ := On(q).UpdateSRanges(ctx, sid, tbl, tf, start, start+50, false); err_ != nil {
			t.Fatalf("UpdateSRanges: %v", err_)
		}
	}
	hasData := false
	rows, total, findErr := On(q).FindSRanges(ctx, FindSRangesArgs{Sid: sid, Table: tbl, TimeFrame: tf, HasData: &hasData, Offset: 1, Limit: 5})
	if findErr != nil {
		t.Fatal(findErr)
	}
	if total != 3 || len(rows) != 2 || rows[0].StartMs != 300 || rows[1].StartMs != 100 {
		t.Fatalf("total=%d rows=%d", total, len(rows))
	}
}

// A larger bar downloaded directly must survive an aggregation window that reaches a bucket without any source
// row (a 1m download starting at 05:00 aggregates from the 15m bucket before it).
func TestAggregateBarsKeepsBucketsWithoutSourceRows(t *testing.T) {
	testutil.RequireIntegration(t)
	catalogtest.OpenIntegrationPg(t)

	const base = int64(1_700_000_100_000)
	sid := testutil.UniqueSID(2_100_000)
	ctx := context.Background()
	q, conn, err := catalogtest.IntegrationConn(ctx)
	if err != nil {
		t.Fatalf("Conn fail: %v", err)
	}
	defer conn.Release()
	cleanup := func() {
		for _, table := range []string{"bar_crypto_1m", "bar_crypto_5m"} {
			if _, execErr := q.DB.Exec(ctx, `DELETE FROM `+table+` WHERE sid = $1`, sid); execErr != nil {
				t.Errorf("cleanup %s: %v", table, execErr)
			}
		}
		if _, execErr := q.DB.Exec(ctx, `DELETE FROM sranges WHERE sid = $1`, sid); execErr != nil {
			t.Errorf("cleanup sranges: %v", execErr)
		}
	}
	cleanup()
	defer cleanup()
	insert := func(table string, at int64) {
		if _, execErr := q.DB.Exec(ctx, `INSERT INTO `+table+` (sid, time, open, high, low, close, volume, quote, buy_volume, trade_num)
VALUES ($1, $2, 1, 1, 1, 1, 1, 1, 1, 1)`, sid, at); execErr != nil {
			t.Fatal(execErr)
		}
	}
	// 5m bars downloaded directly in buckets 0 and 2; 1m source only for bucket 1.
	insert("bar_crypto_5m", base)
	insert("bar_crypto_5m", base+600_000)
	for index := int64(0); index < 5; index++ {
		insert("bar_crypto_1m", base+300_000+index*60_000)
	}
	job := &aggJob{item: orm.NewKlineAgg("5m", "1m", "", "", "", "", ""), exs: &orm.Instrument{ID: sid},
		cal: calendar.FullDay, sid: sid, aggStart: base, endMS: base + 900_000, aggFrom: "1m"}
	if err := (pgSeries{}).AggregateBars(ctx, q, job); err != nil {
		t.Fatal(err)
	}
	var count int
	if scanErr := q.DB.QueryRow(ctx, `SELECT count(*) FROM bar_crypto_5m WHERE sid = $1`, sid).Scan(&count); scanErr != nil {
		t.Fatal(scanErr)
	}
	if count != 3 {
		t.Fatalf("5m bars=%d, want the two downloaded ones and the aggregated one", count)
	}
}
