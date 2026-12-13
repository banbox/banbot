package data

import (
	"reflect"
	"slices"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"
)

func limitGapDeps(live bool) (*RuntimeDeps, *observer.ObservedLogs) {
	sink, logs := observer.New(zapcore.WarnLevel)
	clock := btime.NewClockState(true, nil)
	return &RuntimeDeps{
		Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBy(!live, live)), core.WithLogger(zap.New(sink))), Clock: clock},
	}, logs
}

func limitGapFeeder(deps *RuntimeDeps, ins *orm.Instrument) *Feeder {
	return &Feeder{Instrument: ins, Deps: deps, CallBack: func(*orm.DataSeries) {}}
}

func limitGapBar(timeMS int64, values map[string]any) []*orm.DataSeries {
	row := map[string]any{"open": 10.0, "high": 11.0, "low": 9.0, "close": 10.5, "volume": 100.0}
	for name, val := range values {
		row[name] = val
	}
	return []*orm.DataSeries{{TimeMS: timeMS, Values: row}}
}

// A back-test warns once per instrument and run when a traded bar of a family with price-band columns carries
// no band (NULL or absent = unknown), and the instrument joins the set other layers read.
func TestFeederWarnsOncePerInstrumentWhenLimitBandMissing(t *testing.T) {
	const minMS = int64(60_000)
	deps, logs := limitGapDeps(false)
	deps.EnableScopes()
	stock := &orm.Instrument{ID: 11, Scope: "XSHG", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "600000.SH", Quote: "CNY"}
	fed := &orm.Instrument{ID: 12, Scope: "XSHG", Asset: banexg.AssetETF, Kind: orm.KindSpot, Symbol: "510300.SH", Quote: "CNY"}
	coin := &orm.Instrument{ID: 13, Scope: "binance", Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	future := &orm.Instrument{ID: 14, Scope: "XSGE", Asset: banexg.AssetFuture, Kind: orm.KindFuture, Symbol: "rb2410", Quote: "CNY"}
	band := map[string]any{orm.FieldLimitUp: 11.0, orm.FieldLimitDown: 9.0}
	fire := func(f *Feeder, timeMS int64, values map[string]any) {
		t.Helper()
		if err := f.fireCallBacks("1m", minMS, limitGapBar(timeMS, values)); err != nil {
			t.Fatal(err)
		}
	}

	feeder := limitGapFeeder(deps, stock)
	// Warm-up bars are not traded: an unenriched one says nothing.
	feeder.IsWarmUp = true
	fire(feeder, 1*minMS, nil)
	feeder.IsWarmUp = false
	fire(feeder, 2*minMS, band)
	if feeder.LimitMissing() || len(deps.MissingLimitSids()) != 0 || logs.Len() != 0 {
		t.Fatalf("enriched bars must not be reported: sids=%v logs=%d", deps.MissingLimitSids(), logs.Len())
	}
	// NULL is a present key with a nil value; one missing side is enough.
	fire(feeder, 3*minMS, map[string]any{orm.FieldLimitUp: 11.0, orm.FieldLimitDown: nil})
	if !feeder.LimitMissing() || !deps.LimitMissing(stock.ID) || logs.Len() != 1 {
		t.Fatalf("a NULL limit must be reported once: missing=%v logs=%d", feeder.LimitMissing(), logs.Len())
	}
	entry := logs.All()[0].ContextMap()
	if entry["pair"] != stock.Symbol || entry["column"] != orm.FieldLimitDown || entry["bar"] != 3*minMS {
		t.Fatalf("warning fields = %v", entry)
	}
	fire(feeder, 4*minMS, nil)
	fire(feeder, 5*minMS, band)
	// Another feeder of the same instrument (another timeframe set) does not warn again.
	again := limitGapFeeder(deps, stock)
	fire(again, 6*minMS, nil)
	if logs.Len() != 1 || !again.LimitMissing() {
		t.Fatalf("one warning per instrument and run, got %d", logs.Len())
	}

	// Absent keys count as missing too; every instrument is reported on its own.
	other := limitGapFeeder(deps, fed)
	fire(other, 7*minMS, band)
	fire(other, 8*minMS, nil)
	// Families without price-band columns are never checked.
	fire(limitGapFeeder(deps, coin), 9*minMS, nil)
	fire(limitGapFeeder(deps, future), 10*minMS, nil)
	if got := deps.MissingLimitSids(); !slices.Equal(got, []int32{stock.ID, fed.ID}) || logs.Len() != 2 {
		t.Fatalf("MissingLimitSids = %v, warnings = %d", got, logs.Len())
	}
	if deps.LimitMissing(coin.ID) || deps.LimitMissing(future.ID) {
		t.Fatalf("a family without a price band was reported")
	}
	// The per-market views of the dependency set share the set.
	view := *deps
	if !view.LimitMissing(fed.ID) {
		t.Fatalf("a view of the dependency set must answer from the shared set")
	}
}

// A dependency set built as a literal has no shared set: the feeder still warns once and answers for itself.
// Live bars are never enriched: they are tracked, without one warning per instrument.
func TestFeederLimitBandWithoutSharedSetAndLive(t *testing.T) {
	const minMS = int64(60_000)
	stock := &orm.Instrument{ID: 21, Scope: "XSHG", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "600001.SH", Quote: "CNY"}
	deps, logs := limitGapDeps(false)
	feeder := limitGapFeeder(deps, stock)
	for i := int64(1); i <= 3; i++ {
		if err := feeder.fireCallBacks("1m", minMS, limitGapBar(i*minMS, nil)); err != nil {
			t.Fatal(err)
		}
	}
	if !feeder.LimitMissing() || logs.Len() != 1 || deps.MissingLimitSids() != nil || deps.LimitMissing(stock.ID) {
		t.Fatalf("literal deps: missing=%v logs=%d sids=%v", feeder.LimitMissing(), logs.Len(), deps.MissingLimitSids())
	}

	live, liveLogs := limitGapDeps(true)
	live.EnableScopes()
	liveFeeder := limitGapFeeder(live, stock)
	if err := liveFeeder.fireCallBacks("1m", minMS, limitGapBar(minMS, nil)); err != nil {
		t.Fatal(err)
	}
	if !live.LimitMissing(stock.ID) || !liveFeeder.LimitMissing() {
		t.Fatalf("live bars without a band must be tracked")
	}
	for _, entry := range liveLogs.All() {
		if entry.Message == "bars carry no price limits: the price band is unknown (not absent) for this instrument" {
			t.Fatalf("live mode must not warn per instrument")
		}
	}
}

// The loader reads the price band with every bar of a family that stores it, whatever the strategies ask for.
func TestTfSeriesLoaderReadsPriceBandOfFamily(t *testing.T) {
	stock := &orm.Instrument{ID: 31, Scope: "XSHG", Asset: banexg.AssetStock, Kind: orm.KindSpot, Symbol: "600002.SH", Quote: "CNY"}
	coin := &orm.Instrument{ID: 32, Scope: "binance", Asset: banexg.AssetCrypto, Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	base := orm.DefaultKlineFields()
	loader := &TfSeriesLoader{Instrument: stock, Timeframe: "1m", SubscriptionFields: map[string][]string{"1m": {"my_ext"}}}
	want := append(append([]string(nil), base...), "my_ext", orm.FieldLimitUp, orm.FieldLimitDown)
	if got := loader.readFields(); !reflect.DeepEqual(got, want) {
		t.Fatalf("stock projection = %v\nwant %v", got, want)
	}
	// Asking for the band explicitly does not duplicate it.
	loader.SubscriptionFields["1m"] = []string{orm.FieldLimitDown}
	want = append(append([]string(nil), base...), orm.FieldLimitDown, orm.FieldLimitUp)
	if got := loader.readFields(); !reflect.DeepEqual(got, want) {
		t.Fatalf("stock projection with explicit band = %v\nwant %v", got, want)
	}
	loader = &TfSeriesLoader{Instrument: coin, Timeframe: "1m"}
	if got := loader.readFields(); !reflect.DeepEqual(got, base) {
		t.Fatalf("crypto projection = %v, want %v", got, base)
	}
}
