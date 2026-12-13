package refdata

import (
	"context"
	"math"
	"math/rand"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormtest"
	"github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/orm/storage/storagetest"
	"github.com/banbox/banexg"
)

func TestRealDBQuestRefSeries(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBQuestEnv, "questdb")
	realDBRefSeries(t, storage)
}

func TestRealDBTimescaleRefSeries(t *testing.T) {
	storage, _ := storagetest.RealDBOpen(t, ormtest.RealDBPgEnv, "timescale")
	realDBRefSeries(t, storage)
}

func realDBRefSeries(t *testing.T, storage *ormStorage.Storage) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	store := series.NewSeriesStore(series.NewSeriesRepo(storage))
	catalog := ormCatalog.NewCatalog()
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	sid := int32(1_200_000_000 + rng.Intn(800_000_000))
	run := strings.ToUpper(ormtest.RealDBRunID())
	d := refSeriesDayMS
	day0 := int64(19_000) * d
	cache := func(ins *orm.Instrument, id int32) *orm.Instrument {
		ins.ID = id
		catalog.Cache(ins)
		return catalog.BySID(id)
	}
	a, b, c := "A"+run, "B"+run, "C"+run

	// 1. fx_rate from a venue's daily closes; the second sync asks only for the tail
	venue := &ormtest.RefFakeVenue{Bars: []*banexg.Kline{
		{Time: day0, Close: 1.10}, {Time: day0 + d, Close: 1.20}, {Time: day0 + 2*d, Close: 1.30},
	}}
	fxAB := cache(FXInstrument(a, b), sid)
	n, err := SyncFXRates(ctx, store, venue, "AB", fxAB, day0, day0+3*d)
	if err != nil || n != 3 {
		t.Fatalf("first fx sync wrote %d rows, err=%v", n, err)
	}
	venue.Bars = append(venue.Bars, &banexg.Kline{Time: day0 + 3*d, Close: 1.40}, &banexg.Kline{Time: day0 + 4*d, Close: 1.50})
	venue.BarSince = nil
	n, err = SyncFXRates(ctx, store, venue, "AB", fxAB, day0, day0+4*d+d/2) // the last bar is not finished
	if err != nil || n != 4 || venue.BarSince[0] != day0 {
		// coverage ends at day0+3d, so the sync starts 7 days before it, clamped to the requested start
		t.Fatalf("second fx sync wrote %d rows from %v, err=%v", n, venue.BarSince, err)
	}
	rows, err := store.Read(ctx, NewFXRateSeriesInfo(), fxAB, 0, refSeriesReadEndMS, 0)
	if err != nil || len(rows) != 4 || rows[3].TimeMS != day0+3*d || rows[3].EndMS != day0+4*d || rows[3].Values[FieldFXRate] != 1.40 {
		t.Fatalf("stored fx rows = %d err=%v last=%+v", len(rows), err, rows[len(rows)-1])
	}
	// a long history: only the tail is asked for
	venue.BarSince = nil
	if _, err = SyncFXRates(ctx, store, venue, "AB", fxAB, day0-100*d, day0+4*d+d/2); err != nil || venue.BarSince[0] != day0-100*d {
		t.Fatalf("an earlier start must ask for the history that was never asked for: %v err=%v", venue.BarSince, err)
	}
	// that history is asked for once: the next sync asks only for the tail
	venue.BarSince = nil
	if _, err = SyncFXRates(ctx, store, venue, "AB", fxAB, day0-100*d, day0+4*d+d/2); err != nil ||
		len(venue.BarSince) == 0 || venue.BarSince[0] != day0+4*d-refSeriesLookbackMS {
		t.Fatalf("a repeated sync must ask for the tail only: %v err=%v", venue.BarSince, err)
	}

	// 2. the provider on top of storage: direct, inverse, triangulated, as-of, bars as a fallback
	fxBC := cache(FXInstrument(b, c), sid+1)
	if err := store.WriteBatch(ctx, NewFXRateSeriesInfo(), fxBC, []*orm.DataRecord{
		{Sid: fxBC.ID, TimeMS: day0, EndMS: day0 + d, Closed: true, Values: map[string]any{FieldFXRate: 7.0}},
	}); err != nil {
		t.Fatal(err)
	}
	barCalls := 0
	rates := NewFXRates(context.Background(), FXOptions{Base: b, Loader: NewFXStoreLoader(store, catalog, FXStoreOptions{
		Bars: func(_ context.Context, base, quote string) ([]FXPoint, error) {
			barCalls++
			if base == "D"+run && quote == b {
				return []FXPoint{{day0, 9}}, nil
			}
			return nil, nil
		}})})
	for _, tc := range []struct {
		from, to string
		at       int64
		want     float64
		ok       bool
	}{
		{a, b, day0 + d - 1, 0, false}, // the close of day0 is not known during day0
		{a, b, day0 + d, 1.10, true},
		{a, b, day0 + 4*d, 1.40, true},
		{b, a, day0 + 2*d, 1 / 1.20, true},
		{a, c, day0 + 2*d, 1.20 * 7.0, true},
		{c, a, day0 + 2*d, 1 / (1.20 * 7.0), true},
		{"D" + run, b, day0, 9, true}, // no fx_rate rows: the bar source answers
		{a, "Z" + run, day0 + 2*d, 0, false},
	} {
		got, ok := rates.Rate(tc.from, tc.to, tc.at)
		if ok != tc.ok || !ormtest.FxNear(got, tc.want) {
			t.Fatalf("Rate(%s, %s, %d) = %v %v, want %v %v", tc.from, tc.to, tc.at, got, ok, tc.want, tc.ok)
		}
	}
	if barCalls == 0 {
		t.Fatal("the bar source was never asked")
	}
	// a rate written later is seen after Refresh
	if err := store.WriteBatch(ctx, NewFXRateSeriesInfo(), fxAB, []*orm.DataRecord{
		{Sid: fxAB.ID, TimeMS: day0 + 4*d, EndMS: day0 + 5*d, Closed: true, Values: map[string]any{FieldFXRate: 1.55}},
	}); err != nil {
		t.Fatal(err)
	}
	if v, _ := rates.Rate(a, b, day0+6*d); v != 1.40 {
		t.Fatalf("before the refresh = %v", v)
	}
	if err := rates.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if v, _ := rates.Rate(a, b, day0+6*d); v != 1.55 {
		t.Fatalf("after the refresh = %v", v)
	}

	// 3. yield curve round trip: standard tenors in columns, every tenor in the JSON column, NULL kept
	curveIns := cache(YieldCurveInstrument("refvenue", "par"+run, "USD"), sid+2)
	venue.Curves = []*banexg.YieldCurve{
		{Curve: "par", Time: day0, Yields: map[string]float64{"1M": 0.053, "4M": 0.0525, "10Y": 0.042, "30Y": 0.044}},
		{Curve: "par", Time: day0 + d, Yields: map[string]float64{"1M": 0.054, "10Y": 0.043}},
	}
	if n, err := SyncYieldCurve(ctx, store, venue, curveIns, day0, day0+2*d); err != nil || n != 2 {
		t.Fatalf("curve sync wrote %d rows, err=%v", n, err)
	}
	venue.Curves = append(venue.Curves, &banexg.YieldCurve{Curve: "par", Time: day0 + 2*d, Yields: map[string]float64{"10Y": 0.045}})
	if n, err := SyncYieldCurve(ctx, store, venue, curveIns, day0, day0+3*d); err != nil || n != 3 {
		t.Fatalf("second curve sync wrote %d rows, err=%v", n, err)
	}
	curves, err := store.Read(ctx, NewYieldCurveSeriesInfo(), curveIns, day0, day0+10*d, 0)
	if err != nil || len(curves) != 3 {
		t.Fatalf("stored curves = %d err=%v", len(curves), err)
	}
	if v := curves[0].Values; v["y10y"] != 0.042 || v["y30y"] != 0.044 || v["y1m"] != 0.053 || v["y2y"] != nil {
		t.Fatalf("first curve values = %+v", v)
	}
	if v := curves[1].Values; v["y30y"] != nil || v["y10y"] != 0.043 {
		t.Fatalf("a tenor that was not published must be NULL: %+v", v)
	}
	all, err2 := YieldCurveOf(curves[0])
	if err2 != nil || !reflect.DeepEqual(all, map[string]float64{"1M": 0.053, "4M": 0.0525, "10Y": 0.042, "30Y": 0.044}) {
		t.Fatalf("every tenor of the first curve = %v err=%v", all, err2)
	}
	if curves[2].TimeMS != day0+2*d || curves[2].EndMS != day0+3*d || curves[2].Sid != curveIns.ID {
		t.Fatalf("third curve = %+v", curves[2])
	}

	// 4. swap rates: one row per day, a later sync of the same day replaces it
	swapIns := cache(&orm.Instrument{Scope: "refvenue", Symbol: "S" + run + "/USD", Asset: banexg.AssetForex, Kind: orm.KindSpot,
		Base: "S" + run, Quote: "USD"}, sid+3)
	venue.Swaps = []*banexg.SwapRate{{Symbol: swapIns.Symbol, Long: -0.031, Short: 0.012}}
	if n, err := SyncSwapRates(ctx, store, venue, []*orm.Instrument{swapIns}, day0+d/2); err != nil || n != 1 {
		t.Fatalf("swap sync wrote %d rows, err=%v", n, err)
	}
	venue.Swaps[0].Long = -0.029
	if n, err := SyncSwapRates(ctx, store, venue, []*orm.Instrument{swapIns}, day0+d/2+1000); err != nil || n != 1 {
		t.Fatalf("second swap sync wrote %d rows, err=%v", n, err)
	}
	venue.Swaps[0].Long = -0.02
	if _, err := SyncSwapRates(ctx, store, venue, []*orm.Instrument{swapIns}, day0+d+5); err != nil {
		t.Fatal(err)
	}
	swaps, err := store.Read(ctx, NewSwapRateSeriesInfo(), swapIns, day0, day0+10*d, 0)
	if err != nil || len(swaps) != 2 || swaps[0].Values[FieldSwapLong] != -0.029 || swaps[0].Values[FieldSwapShort] != 0.012 ||
		swaps[1].TimeMS != day0+d || swaps[1].Values[FieldSwapLong] != -0.02 {
		t.Fatalf("stored swap rows = %+v err=%v", swaps, err)
	}

	// 5. bond terms: stored as one row at the issue day, re-synced in place, conventions kept as published
	bondIns := cache(&orm.Instrument{Scope: "refvenue", Symbol: "B" + run, Asset: banexg.AssetBond, Kind: orm.KindSpot, Base: "B" + run, Quote: "USD"}, sid+4)
	terms := ormtest.TestBondInfo()
	terms.Symbol = bondIns.Symbol
	bondVenue := &ormtest.BondVenue{InfoX: terms}
	facts, err := SyncBondInfo(ctx, store, bondVenue, bondIns.Symbol, bondIns)
	if err != nil {
		t.Fatal(err)
	}
	terms.Coupon = 0.045
	if _, err := SyncBondInfo(ctx, store, bondVenue, bondIns.Symbol, bondIns); err != nil {
		t.Fatal(err)
	}
	got, ok, err := LoadBondFacts(ctx, store, bondIns)
	facts.Coupon = 0.045
	if err != nil || !ok || got != facts {
		t.Fatalf("stored bond facts = %+v ok=%v err=%v, want %+v", got, ok, err, facts)
	}
	if _, ok, err := LoadBondFacts(ctx, store, cache(&orm.Instrument{Scope: "refvenue", Symbol: "N" + run, Asset: banexg.AssetBond, Kind: orm.KindSpot}, sid+5)); err != nil || ok {
		t.Fatalf("a bond without terms: ok=%v err=%v", ok, err)
	}

	// 6. venue greeks: a 1m series of the option, values read back as DataSeries.Values
	optIns := cache(&orm.Instrument{Scope: "refvenue", Symbol: "O" + run + "-C", Asset: banexg.AssetStock, Kind: orm.KindOption, Strike: 100, OptType: "call", Expiry: day0 + 30*d}, sid+6)
	gv := &ormtest.GreekVenue{List: []*banexg.OptionGreeks{{Symbol: optIns.Symbol, TimeStamp: day0 + 60000*7 + 5, Delta: 0.52, Gamma: 0.01, MarkIV: 0.31, BidIV: math.NaN()}}}
	if n, err := SyncOptGreeks(ctx, store, gv, []*orm.Instrument{optIns}); err != nil || n != 1 {
		t.Fatalf("greeks sync wrote %d rows, err=%v", n, err)
	}
	grows, err := store.Read(ctx, NewOptGreeksSeriesInfo(), optIns, day0, day0+d, 0)
	if err != nil || len(grows) != 1 || grows[0].TimeMS != day0+60000*7 || grows[0].Values[FieldGreekDelta] != 0.52 || grows[0].Values[FieldGreekBidIV] != nil {
		t.Fatalf("stored greeks = %+v err=%v", grows, err)
	}
}
