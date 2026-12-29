package series

import (
	"context"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
	"github.com/jackc/pgx/v5"
)

func TestSplitAggRunsCutsUnknownBuckets(t *testing.T) {
	runs := [][2]int64{{0, 50}, {60, 80}}
	labels := []int64{0, 20, 40, 60}
	got := splitAggRuns(runs, labels, map[int64]bool{0: true, 40: true, 60: true}, 10)
	if want := [][2]int64{{10, 40}, {70, 80}}; !reflect.DeepEqual(got, want) {
		t.Fatalf("runs = %v, want %v", got, want)
	}
}

type walStub struct {
	*ormtest.VisibilityDBStub
	applied *bool
}

func (s walStub) QueryRow(context.Context, string, ...interface{}) pgx.Row {
	writer := int64(1)
	if *s.applied {
		writer = 2
	}
	return ormtest.ScriptedRow{Values: []any{int64(2), writer, false}}
}

// The extension columns of the target table are read only after its pending writes are applied: a lagging
// read would wipe them when the rebuilt bars replace the rows.
func TestKeepQuestAggExtrasWaitsForPendingWrites(t *testing.T) {
	applied := false
	// VisibilityDBStub reports every WAL as applied, so the wal_tables() row is scripted here.
	db := walStub{applied: &applied, VisibilityDBStub: &ormtest.VisibilityDBStub{
		QueryX: func(sql string, _ ...interface{}) (pgx.Rows, error) {
			if strings.Contains(sql, "table_columns") {
				return ormtest.NewInterfaceRows([][]any{{"sid", "INT", false, false}, {"ts", "TIMESTAMP", false, true}, {"ext", "DOUBLE", false, false}}), nil
			}
			if !applied {
				t.Fatalf("read before the WAL was applied: %s", sql)
			}
			return ormtest.NewInterfaceRows([][]any{{int64(1000), 7.5}, {int64(2000), 8.5}}), nil
		},
	}}
	q := On(storagetest.TestQueries(t, db, true, storagetest.QuestScriptedPoll(2)))
	fam := orm.BarFamilyByName(orm.BarFamilyCrypto)
	bars := []*orm.DataSeries{{TimeMS: 1000, Values: map[string]any{}}, {TimeMS: 2000, Values: map[string]any{"ext": 1.0}}}
	err := q.keepQuestAggExtras(context.Background(), fam, "bar_crypto_15m", 1, bars)
	if err == nil || err.Code != core.ErrDbReadFail || bars[0].Values["ext"] != nil {
		t.Fatalf("lagging table: err=%v values=%v", err, bars[0].Values)
	}
	applied = true
	if err = q.keepQuestAggExtras(context.Background(), fam, "bar_crypto_15m", 1, bars); err != nil {
		t.Fatal(err)
	}
	if bars[0].Values["ext"] != 7.5 || bars[1].Values["ext"] != 1.0 {
		t.Fatalf("values = %v %v, want the stored value filled and the source value kept", bars[0].Values, bars[1].Values)
	}
}

// A source download that starts and ends inside a bucket must not rewrite or remove the bar of the larger
// timeframe downloaded before, nor record a gap for it; complete buckets are rebuilt. Both real servers (see
// realdb_integration_test.go for the environment).
func TestRealDBTimescaleAggPartialSource(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBAggPartialSource(t, storage)
}

func TestRealDBQuestAggPartialSource(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBAggPartialSource(t, storage)
}

func realDBAggPartialSource(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	catalog := ormCatalog.NewCatalog()
	sid := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	ins := &orm.Instrument{ID: sid, Scope: "agg", Kind: orm.KindSpot, Symbol: "AGG" + ormtest.RealDBRunID() + "/USDT",
		Base: "AGG", Quote: "USDT"}
	catalog.Cache(ins)
	const minute, base = int64(60_000), int64(1_700_000_100_000) // aligned to 5m
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, base+100*minute, storage)
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "agg"}})
	insert := func(tf string, step, from, to int64, volume float64, aggBig bool) {
		var rows []*banexg.Kline
		for at := from; at < to; at += step {
			rows = append(rows, &banexg.Kline{Time: base + at*minute, Open: 1, High: 1, Low: 1, Close: 1, Volume: volume})
		}
		if _, err := On(sess).InsertKLinesAuto(ctx, tf, ins, rows, aggBig); err != nil {
			t.Fatalf("insert %s [%d,%d): %v", tf, from, to, err)
		}
	}
	insert("5m", 5, 0, 15, 100, false) // three 5m bars "downloaded" directly
	// 1m source covering minutes [2,13): bucket 0 and bucket 2 are only partly fetched
	insert("1m", 1, 2, 13, 1, true)
	volumes := func() map[int64]float64 {
		column := "time"
		if storage.IsQuestDB() {
			column = "cast(ts as long)/1000"
		}
		rows, err := q.DB.Query(ctx, "SELECT "+column+", volume FROM bar_crypto_5m WHERE sid = $1", sid)
		if err != nil {
			t.Fatal(err)
		}
		defer rows.Close()
		out := map[int64]float64{}
		for rows.Next() {
			var at int64
			var volume float64
			if err = rows.Scan(&at, &volume); err != nil {
				t.Fatal(err)
			}
			out[(at-base)/minute] = volume
		}
		return out
	}
	wantVolumes := func(what string, want map[int64]float64) {
		ormtest.RealDBEventually(t, what, func() bool { return reflect.DeepEqual(volumes(), want) })
		if got := volumes(); !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: 5m volumes = %v, want %v", what, got, want)
		}
	}
	wantVolumes("partial buckets untouched", map[int64]float64{0: 100, 5: 5, 10: 100})
	spans, err := On(sess).ListSRanges(ctx, sid, ins.BarTable("5m"), "5m", base, base+15*minute)
	if err != nil {
		t.Fatal(err)
	}
	for _, span := range spans {
		if !span.HasData {
			t.Fatalf("gap recorded over a stored bar: %+v", span)
		}
	}
	insert("1m", 1, 13, 15, 1, true) // bucket 2 is now complete
	wantVolumes("completed bucket rebuilt", map[int64]float64{0: 100, 5: 5, 10: 5})
}

// "correct" rebuilds every aggregated timeframe in one pass, also the ones whose source was just rebuilt
// (1h is downloaded, not aggregated, on a full calendar).
func TestRealDBTimescaleCorrectRebuildsChain(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBCorrectChain(t, storage)
}

func TestRealDBQuestCorrectRebuildsChain(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBCorrectChain(t, storage)
}

func realDBCorrectChain(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	catalog := ormCatalog.NewCatalog()
	sid := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	ins := &orm.Instrument{ID: sid, Scope: "agg", Kind: orm.KindSpot, Symbol: "FIX" + ormtest.RealDBRunID() + "/USDT",
		Base: "FIX", Quote: "USDT"}
	catalog.Cache(ins)
	const minute, base = int64(60_000), int64(1_699_999_200_000) // aligned to 1h
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, base+1000*minute, storage)
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "agg"}})
	rows := make([]*banexg.Kline, 120)
	for i := range rows {
		rows[i] = &banexg.Kline{Time: base + int64(i)*minute, Open: 1, High: 1, Low: 1, Close: 1, Volume: 1}
	}
	if _, err := On(sess).InsertKLinesAuto(ctx, "1m", ins, rows, false); err != nil {
		t.Fatal(err)
	}
	ormtest.RealDBEventually(t, "1m coverage", func() bool {
		start, stop := On(sess).GetKlineRange(ctx, sid, "1m")
		return start == base && stop == base+120*minute
	})
	if err := On(sess).syncKlineSid(ctx, sid, map[string]map[int32][2]int64{"1m": {sid: {base, base + 120*minute}}}); err != nil {
		t.Fatal(err)
	}
	for tf, want := range map[string]int{"5m": 24, "15m": 8} {
		got := -1
		ormtest.RealDBEventually(t, "rebuilt "+tf, func() bool {
			if err := q.DB.QueryRow(ctx, "SELECT count(*) FROM bar_crypto_"+tf+" WHERE sid = $1", sid).Scan(&got); err != nil {
				t.Fatal(err)
			}
			return got == want
		})
	}
}

// Minutes without a trade are not published by venues. Once reported (CoverQuietGap) the buckets holding them are
// built like a bulk download of the same span builds them; a long silence stays unknown.
func TestRealDBTimescaleAggQuietMinutes(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBAggQuietMinutes(t, storage)
}

func TestRealDBQuestAggQuietMinutes(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBAggQuietMinutes(t, storage)
}

func realDBAggQuietMinutes(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	catalog := ormCatalog.NewCatalog()
	sid := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	ins := &orm.Instrument{ID: sid, Scope: "agg", Kind: orm.KindSpot, Symbol: "QUIET" + ormtest.RealDBRunID() + "/USDT",
		Base: "QUIET", Quote: "USDT"}
	catalog.Cache(ins)
	const minute, base = int64(60_000), int64(1_700_000_100_000) // aligned to 5m
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, base+500*minute, storage)
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "agg"}})
	// the live writer: one batch per arrival, with the gap before it reported when the minutes were skipped
	stored := int64(0)
	push := func(from, to int64) {
		var rows []*banexg.Kline
		for at := from; at < to; at++ {
			rows = append(rows, &banexg.Kline{Time: base + at*minute, Open: 1, High: 1, Low: 1, Close: 1, Volume: 1})
		}
		gap := stored > 0 && from > stored
		if gap {
			if err := On(sess).CoverQuietGap(ctx, ins, "1m", base+stored*minute, base+from*minute); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := On(sess).InsertKLinesAuto(ctx, "1m", ins, rows, true); err != nil {
			t.Fatalf("insert [%d,%d): %v", from, to, err)
		}
		if gap {
			if err := On(sess).UpdateBigHyper(ctx, ins, "1m", base+stored*minute, base+to*minute); err != nil {
				t.Fatal(err)
			}
		}
		stored = to
	}
	push(0, 3)   // minutes 3,4 quiet: the trailing minutes of bucket 0
	push(5, 6)   // minute 6 quiet: inside bucket 1
	push(7, 10)  // full
	push(12, 15) // minutes 10,11 quiet: the leading minutes of bucket 2
	push(15, 16)
	push(100, 101) // a silence over an hour is not taken as fetched
	push(101, 105)
	column := "time"
	if storage.IsQuestDB() {
		column = "cast(ts as long)/1000"
	}
	want := map[int64]float64{0: 3, 5: 4, 10: 3, 100: 5}
	var got map[int64]float64
	deadline := time.Now().Add(30 * time.Second)
	for {
		rows, err := q.DB.Query(ctx, "SELECT "+column+", volume FROM bar_crypto_5m WHERE sid = $1", sid)
		if err != nil {
			t.Fatal(err)
		}
		got = map[int64]float64{}
		for rows.Next() {
			var at int64
			var volume float64
			if err = rows.Scan(&at, &volume); err != nil {
				t.Fatal(err)
			}
			got[(at-base)/minute] = volume
		}
		rows.Close()
		if reflect.DeepEqual(got, want) || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("5m bars (minute: volume) = %v, want %v", got, want)
	}
}

// Extension columns of the source timeframe reach the larger bars on both backends, aggregated by their rule
// (default last), and a column only the larger timeframe has survives the rebuild.
func TestRealDBTimescaleAggExtensionColumns(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBAggExtensionColumns(t, storage)
}

func TestRealDBQuestAggExtensionColumns(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBAggExtensionColumns(t, storage)
}

func realDBAggExtensionColumns(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	catalog := ormCatalog.NewCatalog()
	sid := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
	ins := &orm.Instrument{ID: sid, Scope: "agg", Kind: orm.KindSpot, Symbol: "EXT" + ormtest.RealDBRunID() + "/USDT",
		Base: "EXT", Quote: "USDT"}
	catalog.Cache(ins)
	const minute, base = int64(60_000), int64(1_700_000_100_000)
	options := ormStorage.NewKlineRuntimeOptions(nil, nil, base+500*minute, storage)
	sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "agg"}})
	last, sum, only5 := "agg_ext_last", "agg_ext_sum", "agg_ext_only5"
	orm.RegisterFieldAggRule(sum, "sum")
	for tf, names := range map[string][]string{"1m": {last, sum}, "5m": {only5}} {
		var fields []orm.SeriesField
		for _, name := range names {
			fields = append(fields, orm.SeriesField{Name: name, Type: "float"})
		}
		store := NewKLineSeriesStoreWithStorage(NewKLineSeriesInfo("ext"+tf, tf, fields), storage)
		if err := store.EnsureFor(ctx, ins); err != nil {
			t.Fatal(err)
		}
	}
	insert := func(tf string, from, to, step int64, values func(at int64) map[string]any, aggBig bool) {
		var rows []*orm.DataSeries
		for at := from; at < to; at += step {
			vals := map[string]any{"open": 1.0, "high": 1.0, "low": 1.0, "close": 1.0, "volume": 1.0}
			for k, v := range values(at) {
				vals[k] = v
			}
			rows = append(rows, &orm.DataSeries{Sid: sid, TimeMS: base + at*minute, EndMS: base + (at+step)*minute, Values: vals})
		}
		if _, err := On(sess).Insert(ctx, InsertRequest{TimeFrame: tf, Ins: ins, Rows: rows, AggBig: aggBig}); err != nil {
			t.Fatalf("insert %s [%d,%d): %v", tf, from, to, err)
		}
	}
	insert("5m", 0, 5, 5, func(int64) map[string]any { return map[string]any{only5: 42.0} }, false)
	insert("1m", 0, 10, 1, func(at int64) map[string]any {
		return map[string]any{last: float64(at), sum: float64(at)}
	}, true)
	column := "time"
	if storage.IsQuestDB() {
		column = "cast(ts as long)/1000"
	}
	want := map[int64][3]float64{0: {4, 10, 42}, 5: {9, 35, 0}}
	var got map[int64][3]float64
	deadline := time.Now().Add(30 * time.Second)
	for {
		rows, err := q.DB.Query(ctx, "SELECT "+column+", "+last+", "+sum+", "+only5+" FROM bar_crypto_5m WHERE sid = $1", sid)
		if err != nil {
			t.Log(err)
		} else {
			got = map[int64][3]float64{}
			for rows.Next() {
				vals, err := rows.Values()
				if err != nil {
					t.Fatal(err)
				}
				var item [3]float64
				for i := range item {
					item[i], _ = vals[i+1].(float64)
				}
				got[(vals[0].(int64)-base)/minute] = item
			}
			rows.Close()
		}
		if reflect.DeepEqual(got, want) || time.Now().After(deadline) {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("5m extension values (minute: last, sum, only5) = %v, want %v", got, want)
	}
}
