package series

import (
	"context"
	"math/rand"
	"testing"
	"time"

	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/market/calendar/ohlcv"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

// quietAggCases are 5m buckets of 1m source bars {minute, open, high, low, close, volume} and the bar each one
// must give: prices come from the minutes that traded, as venues publish them. Flat minutes are priced outside
// the traded range so that any use of them shows.
var quietAggCases = []struct {
	name string
	src  [][6]float64
	want [5]float64
}{
	{"first minute quiet", [][6]float64{{0, 12, 12, 12, 12, 0}, {1, 9, 11, 8.5, 9.5, 1}, {2, 9.5, 9.6, 9.4, 9.5, 2}, {3, 9.5, 9.5, 9.5, 9.5, 1}, {4, 9.5, 10, 9.5, 10, 1}},
		[5]float64{9, 11, 8.5, 10, 5}},
	{"middle and last minute quiet", [][6]float64{{5, 20, 21, 19, 20, 1}, {6, 25, 25, 25, 25, 0}, {7, 20, 20.5, 19.5, 20, 1}, {8, 20, 20, 20, 20, 1}, {9, 15, 15, 15, 15, 0}},
		[5]float64{20, 21, 19, 20, 3}},
	{"whole bucket quiet", [][6]float64{{10, 7, 7, 7, 7, 0}, {11, 7, 7, 7, 7, 0}, {12, 7, 7, 7, 7, 0}, {13, 7, 7, 7, 7, 0}, {14, 7, 7, 7, 7, 0}},
		[5]float64{7, 7, 7, 7, 0}},
	{"first minute missing", [][6]float64{{16, 40, 40, 40, 40, 0}, {17, 31, 32, 30.5, 31, 1}, {18, 31, 31, 31, 31, 1}, {19, 31, 33, 31, 32, 1}},
		[5]float64{31, 33, 30.5, 32, 3}},
}

func quietAggKlines(base int64, src [][6]float64) []*banexg.Kline {
	out := make([]*banexg.Kline, len(src))
	for i, r := range src {
		out[i] = &banexg.Kline{Time: base + int64(r[0])*60_000, Open: r[1], High: r[2], Low: r[3], Close: r[4], Volume: r[5]}
	}
	return out
}

func wantQuietBar(t *testing.T, what string, got, want [5]float64) {
	t.Helper()
	if got != want {
		t.Errorf("%s: OHLCV = %v, want %v", what, got, want)
	}
}

// The Go aggregation (queries, feeder, QuestDB, session calendars) and the K-line builder.
func TestAggQuietMinutesPrices(t *testing.T) {
	const base = int64(1_700_000_100_000)
	ins := &orm.Instrument{ID: 1, Symbol: "BTC/USDT"}
	for _, c := range quietAggCases {
		klines := quietAggKlines(base, c.src)
		rows := KLinesToSeries(ins, "1m", klines, nil, false, true)
		bars, _, err := orm.ResampleDataSeries(ins, "5m", rows, nil, 300_000, 0, 60_000, nil, false)
		if err != nil || len(bars) != 1 {
			t.Fatalf("%s: bars=%d err=%v", c.name, len(bars), err)
		}
		f, err2 := bars[0].OHLCV()
		if err2 != nil {
			t.Fatal(err2)
		}
		wantQuietBar(t, c.name, [5]float64{f.Open, f.High, f.Low, f.Close, f.Volume}, c.want)
		// incremental: one source bar at a time, resuming from the open bucket
		var prev []*orm.DataSeries
		for _, row := range KLinesToSeries(ins, "1m", klines, nil, false, true) {
			if prev, _, err = orm.ResampleDataSeries(ins, "5m", []*orm.DataSeries{row}, prev, 300_000, 0, 60_000, nil, false); err != nil {
				t.Fatal(err)
			}
		}
		if len(prev) == 1 {
			f, _ = prev[0].OHLCV()
			wantQuietBar(t, c.name+" incremental", [5]float64{f.Open, f.High, f.Low, f.Close, f.Volume}, c.want)
		} else {
			t.Errorf("%s incremental: %d bars", c.name, len(prev))
		}
		built, _ := ohlcvBuild(klines, 300_000, 60_000)
		if len(built) != 1 {
			t.Fatalf("%s: built %d bars", c.name, len(built))
		}
		b := built[0]
		wantQuietBar(t, c.name+" BuildOHLCV", [5]float64{b.Open, b.High, b.Low, b.Close, b.Volume}, c.want)
	}
}

func TestRealDBTimescaleAggQuietPrices(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBAggQuietPrices(t, storage)
}

func TestRealDBQuestAggQuietPrices(t *testing.T) {
	testutil.RequireIntegration(t)
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBAggQuietPrices(t, storage)
}

// The stored 5m bars built while the 1m bars are written, in one batch or one by one.
func realDBAggQuietPrices(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	q, conn, connErr := storage.Conn(ctx)
	if connErr != nil {
		t.Fatal(connErr)
	}
	defer conn.Release()
	const base = int64(1_700_000_100_000)
	for _, single := range []bool{false, true} {
		catalog := ormCatalog.NewCatalog()
		sid := int32(1_200_000_000 + rand.New(rand.NewSource(time.Now().UnixNano())).Intn(800_000_000))
		ins := &orm.Instrument{ID: sid, Scope: "agg", Kind: orm.KindSpot, Symbol: "QUIET" + ormtest.RealDBRunID() + "/USDT",
			Base: "QUIET", Quote: "USDT"}
		catalog.Cache(ins)
		options := ormStorage.NewKlineRuntimeOptions(nil, nil, base+100*60_000, storage)
		sess := ormCatalog.On(q).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(options).
			WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: "agg"}})
		var all []*banexg.Kline
		for _, c := range quietAggCases {
			all = append(all, quietAggKlines(base, c.src)...)
		}
		batches := [][]*banexg.Kline{all}
		if single {
			batches = nil
			for _, k := range all {
				batches = append(batches, []*banexg.Kline{k})
			}
		}
		for i, batch := range batches {
			// the minute nothing was published for is reported as a quiet gap, as the spider does
			if single && i > 0 && batch[0].Time-batches[i-1][0].Time > 60_000 {
				if err := On(sess).CoverQuietGap(ctx, ins, "1m", batches[i-1][0].Time+60_000, batch[0].Time); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := On(sess).InsertKLinesAuto(ctx, "1m", ins, batch, true); err != nil {
				t.Fatal(err)
			}
		}
		column := "time"
		if storage.IsQuestDB() {
			column = "cast(ts as long)/1000"
		}
		read := func() map[int64][5]float64 {
			rows, err := q.DB.Query(ctx, "SELECT "+column+", open, high, low, close, volume FROM bar_crypto_5m WHERE sid = $1", sid)
			if err != nil {
				t.Fatal(err)
			}
			defer rows.Close()
			out := map[int64][5]float64{}
			for rows.Next() {
				var at int64
				var v [5]float64
				if err = rows.Scan(&at, &v[0], &v[1], &v[2], &v[3], &v[4]); err != nil {
					t.Fatal(err)
				}
				out[(at-base)/300_000] = v
			}
			return out
		}
		what := "batch"
		if single {
			what = "bar by bar"
		}
		ormtest.RealDBEventually(t, what, func() bool {
			got := read()
			for i, c := range quietAggCases {
				if got[int64(i)] != c.want {
					return false
				}
			}
			return len(got) == len(quietAggCases)
		})
		got := read()
		for i, c := range quietAggCases {
			wantQuietBar(t, what+" "+c.name, got[int64(i)], c.want)
		}
	}
}

// A bucket with a single bar without a trade is a bar on every Go path, as SQL keeps it.
func TestAggSparseQuietBucket(t *testing.T) {
	const base = int64(1_700_000_100_000)
	klines := quietAggKlines(base, [][6]float64{{0, 6, 6, 6, 6, 0}, {7, 8, 8, 8, 8, 1}})
	built, _ := ohlcvBuild(klines, 300_000, 60_000)
	if len(built) != 2 || built[0].Open != 6 || built[0].Volume != 0 {
		t.Fatalf("built = %v", built)
	}
}

func ohlcvBuild(klines []*banexg.Kline, toMS, fromMS int64) ([]*banexg.Kline, bool) {
	return ohlcv.BuildOHLCV(klines, toMS, 0, nil, fromMS, nil)
}
