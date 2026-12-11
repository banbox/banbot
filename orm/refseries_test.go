package orm

import (
	"context"
	"errors"
	"math"
	"math/rand"
	"reflect"
	"sync"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

func fxNear(a, b float64) bool { return math.Abs(a-b) <= 1e-12*math.Max(1, math.Abs(b)) }

func fxTestRates(opts FXOptions) *FXRates {
	r := NewFXRates(opts)
	r.Set("EUR", "USD", []FXPoint{{100, 1.10}, {200, 1.20}, {300, 1.25}})
	r.Set("USD", "JPY", []FXPoint{{100, 150}, {250, 160}})
	r.Set("USD", "CNH", []FXPoint{{150, 7.2}})
	r.Set("GBP", "EUR", []FXPoint{{100, 1.15}})
	return r
}

func TestFXRatesDirectInverseAndTriangulated(t *testing.T) {
	r := fxTestRates(FXOptions{Base: "USD", Pivots: []string{"EUR"}})
	for _, c := range []struct {
		from, to string
		at       int64
		want     float64
		ok       bool
	}{
		{"USD", "USD", 0, 1, true},            // same currency, no rate needed
		{"EUR", "USD", 99, 0, false},          // before the first rate
		{"EUR", "USD", 100, 1.10, true},       // as-of boundary: a rate is known from its own time
		{"EUR", "USD", 199, 1.10, true},       // the newest rate at or before the time
		{"EUR", "USD", 200, 1.20, true},       //
		{"EUR", "USD", 1 << 50, 1.25, true},   // the last rate holds
		{"USD", "EUR", 200, 1 / 1.20, true},   // inverse
		{"EUR", "JPY", 260, 1.20 * 160, true}, // through the base currency
		{"JPY", "EUR", 260, 1 / (1.20 * 160), true},
		{"CNH", "JPY", 260, 160 / 7.2, true},   // inverse leg then direct leg
		{"EUR", "CNH", 120, 0, false},          // one leg has no rate yet
		{"GBP", "USD", 200, 1.15 * 1.20, true}, // base has no GBP leg: through the pivot EUR
		{"GBP", "CNH", 200, 0, false},          // would need two pivots
		{"EUR", "XXX", 200, 0, false},          // unknown currency
		{"", "USD", 200, 0, false},
	} {
		got, ok := r.Rate(c.from, c.to, c.at)
		if ok != c.ok || !fxNear(got, c.want) {
			t.Fatalf("Rate(%s, %s, %d) = %v %v, want %v %v", c.from, c.to, c.at, got, ok, c.want, c.ok)
		}
		if !ok && got != 0 {
			t.Fatalf("a missing rate must be 0, got %v", got)
		}
	}
	if v, ok := r.Convert(10, "EUR", "USD", 200); !ok || !fxNear(v, 12) {
		t.Fatalf("Convert = %v %v", v, ok)
	}
	var fn FXRateFunc = r.Func()
	if v, ok := fn("USD", "JPY", 100); !ok || v != 150 {
		t.Fatalf("function form = %v %v", v, ok)
	}
	if (*FXRates)(nil).Func() == nil {
		t.Fatal("nil provider must still give a function")
	}
	if _, ok := (*FXRates)(nil).Rate("EUR", "USD", 1); ok {
		t.Fatal("a nil provider knows no rate")
	}
	// without a base currency nothing is triangulated
	if _, ok := fxTestRates(FXOptions{}).Rate("EUR", "JPY", 260); ok {
		t.Fatal("triangulated without a base currency")
	}
}

func TestFXRatesStalenessAndAliases(t *testing.T) {
	r := fxTestRates(FXOptions{Base: "USD", MaxStaleMS: 60, Aliases: map[string]string{"USDX": "USD"}})
	if v, ok := r.Rate("EUR", "USD", 360); !ok || v != 1.25 {
		t.Fatalf("a rate exactly MaxStaleMS old is usable: %v %v", v, ok)
	}
	if v, ok := r.Rate("EUR", "USD", 361); ok || v != 0 {
		t.Fatalf("a stale rate was used: %v %v", v, ok)
	}
	if _, ok := r.Rate("EUR", "JPY", 300); !ok {
		t.Fatal("both legs are fresh at 300")
	}
	if _, ok := r.Rate("EUR", "JPY", 315); ok {
		t.Fatal("the JPY leg (250) is stale at 315")
	}
	// an alias is valued as its target: no rate is invented for currencies that are not aliased
	if v, ok := r.Rate("USDX", "USD", 1); !ok || v != 1 {
		t.Fatalf("alias to itself = %v %v", v, ok)
	}
	if v, ok := r.Rate("EUR", "USDX", 200); !ok || v != 1.20 {
		t.Fatalf("rate into an alias = %v %v", v, ok)
	}
	if _, ok := r.Rate("USDT", "USD", 200); ok {
		t.Fatal("a peg that was not configured must not be assumed")
	}
}

func TestFXRatesLazyLoadRefreshAndPut(t *testing.T) {
	data := map[string][]FXPoint{"EUR/USD": {{200, 1.2}, {100, 1.1}, {150, -1}, {100, 1.15}}}
	calls := map[string]int{}
	var fail error
	r := NewFXRates(FXOptions{Base: "USD", Loader: func(_ context.Context, base, quote string) ([]FXPoint, error) {
		calls[base+"/"+quote]++
		if fail != nil {
			return nil, fail
		}
		return data[base+"/"+quote], nil
	}})
	// unsorted input, a duplicate time (the last wins) and an invalid rate
	if v, ok := r.Rate("EUR", "USD", 120); !ok || v != 1.15 {
		t.Fatalf("Rate = %v %v", v, ok)
	}
	if v, ok := r.Rate("EUR", "USD", 160); !ok || v != 1.15 {
		t.Fatalf("an invalid rate must be dropped: %v %v", v, ok)
	}
	for i := 0; i < 5; i++ {
		r.Rate("EUR", "USD", 150)
		r.Rate("USD", "EUR", 150)
		r.Rate("EUR", "JPY", 150)
	}
	// every pair is read once: also the ones that turned out empty
	want := map[string]int{"EUR/USD": 1, "USD/EUR": 1, "EUR/JPY": 1, "JPY/EUR": 1, "USD/JPY": 1, "JPY/USD": 1}
	if !reflect.DeepEqual(calls, want) {
		t.Fatalf("loader calls = %v", calls)
	}
	if !reflect.DeepEqual(r.Pairs(), []string{"EUR/USD"}) {
		t.Fatalf("pairs = %v", r.Pairs())
	}
	// new rates in storage are seen after a refresh, not before
	data["EUR/USD"] = append(data["EUR/USD"], FXPoint{300, 1.3})
	data["USD/JPY"] = []FXPoint{{100, 150}}
	if v, _ := r.Rate("EUR", "USD", 400); v != 1.2 {
		t.Fatalf("before the refresh = %v", v)
	}
	if err := r.Refresh(context.Background()); err != nil {
		t.Fatal(err)
	}
	if v, _ := r.Rate("EUR", "USD", 400); v != 1.3 {
		t.Fatalf("after the refresh = %v", v)
	}
	if v, ok := r.Rate("EUR", "JPY", 400); !ok || !fxNear(v, 1.3*150) {
		t.Fatalf("a pair that was empty is read again by the refresh: %v %v", v, ok)
	}
	// a failed refresh keeps the cache; a failed first load is tried again
	fail = errors.New("db down")
	if err := r.Refresh(context.Background()); err == nil {
		t.Fatal("refresh must report the loader error")
	}
	if v, _ := r.Rate("EUR", "USD", 400); v != 1.3 {
		t.Fatalf("a failed refresh changed the cache: %v", v)
	}
	if _, ok := r.Rate("AAA", "BBB", 1); ok {
		t.Fatal("no rate while the loader fails")
	}
	fail = nil
	data["AAA/BBB"] = []FXPoint{{1, 2}}
	if v, ok := r.Rate("AAA", "BBB", 1); !ok || v != 2 {
		t.Fatalf("a failed load was remembered: %v %v", v, ok)
	}
	// live update between refreshes
	r.Put("EUR", "USD", 500, 1.4)
	r.Put("EUR", "USD", 500, 1.41)
	r.Put("EUR", "USD", 600, 0) // ignored
	if v, _ := r.Rate("EUR", "USD", 499); v != 1.3 {
		t.Fatalf("before the put time = %v", v)
	}
	if v, _ := r.Rate("EUR", "USD", 10_000); v != 1.41 {
		t.Fatalf("after the put = %v", v)
	}
}

func TestFXSeriesCursorMatchesBinarySearch(t *testing.T) {
	rng := rand.New(rand.NewSource(3))
	var points []FXPoint
	ts := int64(0)
	for i := 0; i < 500; i++ {
		ts += int64(1 + rng.Intn(50))
		points = append(points, FXPoint{ts, 1 + rng.Float64()})
	}
	s := newFXSeries(points)
	brute := func(at int64) (float64, bool) {
		rate, ok := 0.0, false
		for _, p := range points {
			if p.TimeMS <= at {
				rate, ok = p.Rate, true
			}
		}
		return rate, ok
	}
	at := int64(-5)
	for i := 0; i < 5000; i++ {
		switch rng.Intn(10) {
		case 0:
			at = int64(rng.Intn(int(ts) + 100)) // a jump, also backwards
		default:
			at += int64(rng.Intn(30)) // the back-test pattern: forward in small steps
		}
		got, ok := s.at(at, 0)
		want, wantOK := brute(at)
		if got != want || ok != wantOK {
			t.Fatalf("at %d: %v %v, want %v %v", at, got, ok, want, wantOK)
		}
	}
}

func TestFXRatesConcurrentLookupsAndWrites(t *testing.T) {
	r := NewFXRates(FXOptions{Base: "USD", Loader: func(_ context.Context, base, quote string) ([]FXPoint, error) {
		if base == "EUR" && quote == "USD" {
			return []FXPoint{{1, 1.1}}, nil
		}
		return nil, nil
	}})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(g int) {
			defer wg.Done()
			for i := 0; i < 2000; i++ {
				if v, ok := r.Rate("EUR", "USD", int64(1+i)); !ok || v < 1.1 {
					t.Errorf("Rate = %v %v", v, ok)
					return
				}
				r.Rate("USD", "JPY", int64(i))
				if g == 0 && i%100 == 0 {
					r.Put("EUR", "USD", int64(10_000+i), 1.2)
					_ = r.Refresh(context.Background())
				}
			}
		}(g)
	}
	wg.Wait()
}

func fxBenchRates() *FXRates {
	r := NewFXRates(FXOptions{Base: "USD", Aliases: map[string]string{"USDX": "USD"}})
	for _, pair := range [][2]string{{"EUR", "USD"}, {"USD", "JPY"}, {"USD", "CNH"}, {"GBP", "USD"}} {
		points := make([]FXPoint, 5000)
		for i := range points {
			points[i] = FXPoint{int64(i) * refSeriesDayMS, 1 + float64(i%97)/100}
		}
		r.Set(pair[0], pair[1], points)
	}
	return r
}

func TestFXRatesHitPathDoesNotAllocate(t *testing.T) {
	r := fxBenchRates()
	r.Rate("EUR", "JPY", 5) // load the (empty) direct and inverse pairs once
	i := int64(0)
	allocs := testing.AllocsPerRun(500, func() {
		i += refSeriesDayMS / 3
		if _, ok := r.Rate("EUR", "USD", i); !ok {
			t.Fatal("direct miss")
		}
		if _, ok := r.Rate("JPY", "USD", i); !ok {
			t.Fatal("inverse miss")
		}
		if _, ok := r.Rate("EUR", "JPY", i); !ok {
			t.Fatal("triangulated miss")
		}
		if _, ok := r.Rate("USDX", "USD", i); !ok {
			t.Fatal("alias miss")
		}
	})
	if allocs != 0 {
		t.Fatalf("Rate allocates %v times per run", allocs)
	}
}

func BenchmarkFXRatesRateDirect(b *testing.B) {
	r := fxBenchRates()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Rate("EUR", "USD", int64(i%5000)*refSeriesDayMS)
	}
}

func BenchmarkFXRatesRateTriangulated(b *testing.B) {
	r := fxBenchRates()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Rate("EUR", "JPY", int64(i%5000)*refSeriesDayMS)
	}
}

func BenchmarkFXRatesRateRandomTime(b *testing.B) {
	r := fxBenchRates()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		r.Rate("EUR", "USD", int64((i*7919)%5000)*refSeriesDayMS)
	}
}

// --- series ---

func TestYieldCurveRecordsKeepEveryTenor(t *testing.T) {
	info := NewYieldCurveSeriesInfo()
	if info.Binding.Table != "yield_curve_1d" || len(info.Binding.Fields) != len(YieldCurveTenors())+1 {
		t.Fatalf("yield curve binding = %+v", info.Binding)
	}
	if f, ok := YieldCurveField(" 10y "); !ok || f != "y10y" {
		t.Fatalf("field of 10Y = %q %v", f, ok)
	}
	if _, ok := YieldCurveField("4M"); ok {
		t.Fatal("4M has no column of its own")
	}
	rows := YieldCurveRecords(9, []*banexg.YieldCurve{
		{Curve: "par", Time: 2 * refSeriesDayMS, Yields: map[string]float64{"1M": 0.053, "4M": 0.052, "10Y": 0.042}},
		{Curve: "par", Time: refSeriesDayMS, Yields: map[string]float64{"10y": 0.041, "bad": math.NaN()}},
		{Curve: "par", Time: 5 * refSeriesDayMS, Yields: map[string]float64{"10Y": 0.05}}, // outside the range
		{Curve: "par", Time: 3 * refSeriesDayMS},                                          // empty
		nil,
	}, refSeriesDayMS, 5*refSeriesDayMS)
	if len(rows) != 2 || rows[0].TimeMS != refSeriesDayMS || rows[0].EndMS != 2*refSeriesDayMS || rows[1].Sid != 9 {
		t.Fatalf("rows = %+v", rows)
	}
	if rows[1].Values["y10y"] != 0.042 || rows[1].Values["y1m"] != 0.053 || rows[1].Values[FieldCurveTenors] != `{"10Y":0.042,"1M":0.053,"4M":0.052}` {
		t.Fatalf("values = %+v", rows[1].Values)
	}
	if _, has := rows[1].Values["y2y"]; has {
		t.Fatal("a tenor the source did not publish must stay NULL, not 0")
	}
	curve, err := YieldCurveOf(&DataSeries{Values: rows[1].Values})
	if err != nil || !reflect.DeepEqual(curve, map[string]float64{"1M": 0.053, "4M": 0.052, "10Y": 0.042}) {
		t.Fatalf("curve = %v err=%v", curve, err)
	}
	ins := YieldCurveInstrument("ustreasury", "par", "USD")
	if ins.Scope != ScopeCustom || ins.Symbol != "YC:ustreasury:par" || ins.Product != "ustreasury" || ins.Base != "par" {
		t.Fatalf("curve instrument = %+v", ins)
	}
	if fx := FXInstrument("EUR", "USD"); fx.Scope != ScopeCustom || fx.Symbol != "EUR/USD" || fx.Asset != banexg.AssetForex {
		t.Fatalf("fx instrument = %+v", fx)
	}
}

// refFakeVenue serves curves, swap rates and daily bars from fixed data and records what it is asked for.
type refFakeVenue struct {
	banexg.BanExchange
	curves     []*banexg.YieldCurve
	swaps      []*banexg.SwapRate
	bars       []*banexg.Kline
	curveSince []int64
	barSince   []int64
}

func (v *refFakeVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "refvenue"} }

func (v *refFakeVenue) FetchYieldCurves(_ string, since int64, _ int, _ map[string]interface{}) ([]*banexg.YieldCurve, *errs.Error) {
	v.curveSince = append(v.curveSince, since)
	var out []*banexg.YieldCurve
	for _, c := range v.curves {
		if c.Time >= since {
			out = append(out, c)
		}
	}
	return out, nil
}

func (v *refFakeVenue) FetchSwapRates(symbols []string, _ map[string]interface{}) ([]*banexg.SwapRate, *errs.Error) {
	var out []*banexg.SwapRate
	for _, s := range v.swaps {
		for _, symbol := range symbols {
			if s.Symbol == symbol {
				out = append(out, s)
			}
		}
	}
	return out, nil
}

func (v *refFakeVenue) FetchOHLCV(_, _ string, since int64, limit int, params map[string]interface{}) ([]*banexg.Kline, *errs.Error) {
	v.barSince = append(v.barSince, since)
	until, _ := params[banexg.ParamUntil].(int64)
	var out []*banexg.Kline
	for _, bar := range v.bars {
		if bar.Time >= since && (until <= 0 || bar.Time < until) && len(out) < min(limit, 2) { // pages of 2
			out = append(out, bar)
		}
	}
	return out, nil
}

// refBareVenue has none of the capabilities.
type refBareVenue struct{ banexg.BanExchange }

func (v *refBareVenue) Info() *banexg.ExgInfo { return &banexg.ExgInfo{ID: "bare"} }

func TestRefSeriesFetchersConvertVenueData(t *testing.T) {
	d := refSeriesDayMS
	venue := &refFakeVenue{
		swaps: []*banexg.SwapRate{{Symbol: "EUR/USD", Long: -0.031, Short: 0.012}, {Symbol: "ZZZ", Long: 1}, {Symbol: "XAU/USD", Long: math.NaN()}},
		bars: []*banexg.Kline{{Time: 1 * d, Close: 1.1}, {Time: 2 * d, Close: 1.2}, {Time: 3 * d, Close: 0}, {Time: 4 * d, Close: 1.4},
			{Time: 5 * d, Close: 1.5}},
	}
	eur := &Instrument{ID: 5, Symbol: "EUR/USD"}
	xau := &Instrument{ID: 6, Symbol: "XAU/USD"}
	swaps, err := FetchSwapRateRecords(venue, []*Instrument{eur, xau, nil}, 10*d+123)
	if err != nil || len(swaps) != 1 || swaps[5].TimeMS != 10*d || swaps[5].EndMS != 11*d ||
		swaps[5].Values[FieldSwapLong] != -0.031 || swaps[5].Values[FieldSwapShort] != 0.012 {
		t.Fatalf("swap rows = %+v err=%v", swaps, err)
	}
	if _, err := FetchSwapRateRecords(&refBareVenue{}, []*Instrument{eur}, 10*d); err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("a venue without swap rates: %v", err)
	}
	if _, err := FetchYieldCurveRecords(&refBareVenue{}, &Instrument{ID: 1, Base: "par"}, 1, 2); err == nil || err.Code != errs.CodeNotSupport {
		t.Fatalf("a venue without yield curves: %v", err)
	}
	// daily closes become rates; the bar that is not finished at endMS and the bar without a close are left out
	fx := &Instrument{ID: 7, Symbol: "EUR/USD", Scope: ScopeCustom}
	rows, err := FetchFXRateRecords(venue, "EUR/USD", fx, 1*d, 5*d+d/2)
	if err != nil || len(rows) != 3 || rows[0].TimeMS != 1*d || rows[2].TimeMS != 4*d || rows[2].EndMS != 5*d || rows[2].Values[FieldFXRate] != 1.4 {
		t.Fatalf("fx rows = %+v err=%v", rows, err)
	}
	if want := []int64{1 * d, 3 * d, 5 * d}; !reflect.DeepEqual(venue.barSince, want) {
		t.Fatalf("bar pages asked from %v, want %v", venue.barSince, want)
	}
	points := FXSeriesPoints(RecordsToSeries(NewFXRateSeriesInfo(), fx, rows), FieldFXRate)
	if !reflect.DeepEqual(points, []FXPoint{{2 * d, 1.1}, {3 * d, 1.2}, {5 * d, 1.4}}) {
		t.Fatalf("a rate is known from the end of its bar: %+v", points)
	}
	if bars := FXBarPoints([]*DataSeries{{TimeMS: d, EndMS: 2 * d, Values: map[string]any{"close": 7.1}}, {TimeMS: 2 * d, Values: map[string]any{"close": 0.0}}}); !reflect.DeepEqual(bars, []FXPoint{{2 * d, 7.1}}) {
		t.Fatalf("bar points = %+v", bars)
	}
}
