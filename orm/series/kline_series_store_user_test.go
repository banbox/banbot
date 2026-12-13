package series

import (
	"context"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

// TestRealDBQuestKLineSeriesStoreUserFlow / TestRealDBTimescaleKLineSeriesStoreUserFlow follow the guide of
// "K-Line Extension Fields" step by step on a real server: download (here: insert) the K-lines first, define the
// extension with NewKLineSeriesInfo, write it with NewKLineSeriesStoreWithStorage(...).Write, and read the column
// back both through the store and through the ordinary K-line field projection that a `kline` subscription uses.
func TestRealDBQuestKLineSeriesStoreUserFlow(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBKLineSeriesStoreUserFlow(t, storage, dataDir)
}

func TestRealDBTimescaleKLineSeriesStoreUserFlow(t *testing.T) {
	storage, dataDir := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescaledb")
	realDBKLineSeriesStoreUserFlow(t, storage, dataDir)
}

func realDBKLineSeriesStoreUserFlow(t *testing.T, storage *ormStorage.Storage, dataDir string) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	run := ormtest.RealDBRunID()
	scope := "kss" + run
	catalog := ormCatalog.NewCatalogWithStorage(storage, ormCatalog.NewSIDAllocatorForStorage(storage.Identity(), dataDir), scope)
	if err := ormCatalog.BindExSymbolRecoveryDir(catalog, dataDir); err != nil {
		t.Fatal(err)
	}
	if err := catalog.EnsureInstruments(ctx, []*orm.Instrument{{Scope: scope, Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Symbol: "KSS" + run + "/USDT", Base: "KSS" + run, Quote: "USDT"}}); err != nil {
		t.Fatal(err)
	}
	target := catalog.Get(scope, "KSS"+run+"/USDT")
	if target == nil {
		t.Fatal("instrument was not stored")
	}
	const tf, hour = "1h", int64(3_600_000)
	start := int64(1_735_689_600_000)
	q0, conn, err := storage.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	q := ormCatalog.On(q0).WithSeriesCatalog(catalog).WithKlineRuntimeOptions(ormStorage.KlineRuntimeOptions{Storage: storage, ClockValid: true, NowMS: start + 400*24*hour}).
		WithExchange(&ormtest.QuestVisibilityExchangeStub{InfoX: &banexg.ExgInfo{ID: scope}})

	// 1. the K-lines exist first
	var bars []*orm.DataSeries
	for i := int64(0); i < 3; i++ {
		ts := start + i*hour
		bars = append(bars, &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: target.ID, TimeFrame: tf, TimeMS: ts, EndMS: ts + hour, Closed: true, Ins: target,
			Values: map[string]any{"open": 1.0, "high": 2.0, "low": 0.5, "close": 1.5 + float64(i), "volume": 10.0, "quote": 15.0, "buy_volume": 4.0, "trade_num": int64(7)}})
	}
	if n, insErr := On(q).Insert(ctx, InsertRequest{TimeFrame: tf, Ins: target, Rows: bars}); insErr != nil || n != 3 {
		t.Fatalf("insert bars: n=%d err=%v", n, insErr)
	}

	// 2. the extension column, written like the guide shows
	info := NewKLineSeriesInfo("oi_ext", tf, []orm.SeriesField{{Name: "oi_ext", Type: "float"}})
	store := NewKLineSeriesStoreWithStorage(info, storage)
	rows := []*orm.DataRecord{
		{TimeMS: start, Values: map[string]any{"oi_ext": 12345.0}},
		{TimeMS: start + hour, Values: map[string]any{"oi_ext": nil}}, // NULL is data, not "missing"
		{TimeMS: start + 2*hour, Values: map[string]any{"oi_ext": 7.5}},
	}
	if err := store.Write(ctx, target, rows); err != nil {
		t.Fatalf("write extension: %v", err)
	}
	// extension writes never create K-lines
	if err := store.Write(ctx, target, []*orm.DataRecord{{TimeMS: start + 99*hour, Values: map[string]any{"oi_ext": 1.0}}}); err == nil {
		t.Fatal("an extension write onto a missing K-line must fail")
	}
	// built-in names cannot be extension columns
	if err := NewKLineSeriesStoreWithStorage(NewKLineSeriesInfo("x", tf, []orm.SeriesField{{Name: "close", Type: "float"}}), storage).
		EnsureFor(ctx, target); err == nil {
		t.Fatal("a reserved column name must be rejected")
	}

	// 3. read it back; QuestDB WAL rows become visible asynchronously
	check := func(rowsGot []*orm.DataSeries) bool {
		return len(rowsGot) == 3 && rowsGot[0].Values["oi_ext"] == 12345.0 && rowsGot[1].Values["oi_ext"] == nil && rowsGot[2].Values["oi_ext"] == 7.5
	}
	var viaStore, viaFields []*orm.DataSeries
	for deadline := time.Now().Add(30 * time.Second); ; time.Sleep(100 * time.Millisecond) {
		var rerr error
		if got, e := store.Read(ctx, target, start, start+3*hour, 0); e != nil {
			rerr = e
		} else {
			viaStore = got
		}
		if _, got, e := On(q).GetSeriesFields(ctx, target, tf, []string{"close", "oi_ext"}, start, start+3*hour, 0, false); e != nil {
			rerr = e
		} else {
			viaFields = got
		}
		if rerr == nil && check(viaStore) && check(viaFields) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("extension rows not visible: err=%v store=%+v fields=%+v", rerr, viaStore, viaFields)
		}
	}
	if viaFields[2].Values["close"] != 3.5 {
		t.Fatalf("the K-line fields stay readable beside the extension: %+v", viaFields[2].Values)
	}
}
