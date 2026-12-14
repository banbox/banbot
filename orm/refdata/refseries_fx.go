package refdata

import (
	"context"
	"math"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormstorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// FX rates for valuing amounts of one currency in another (the multi-currency ledger, reports, risk).
//
// A rate is quoted as "one unit of base costs rate units of quote" and is stored as the ordinary series fx_rate
// (timeframe 1d, field rate) of the custom instrument "BASE/QUOTE" (FXInstrument). A row's rate is usable from
// the row's end time on: a daily close stamped at the start of its day is not known during that day.
//
// FXRates answers as-of lookups from an in-memory copy of those series:
//
//   - from == to: 1.
//   - the pair itself, else its inverse (1 / rate of to/from);
//   - else through the base currency and then each pivot currency in order: from -> pivot -> to, each leg direct
//     or inverse and as-of the same time;
//   - anything else is (0, false). A missing rate is never 1 and never (0, true).
//
// Currencies that are worth the same by decision of the user (a stablecoin and its peg) are not hardcoded:
// FXOptions.Aliases maps a currency to the one it is valued as, and the composition root fills it from
// configuration.
const (
	SeriesSourceFXRate  = "fx_rate"
	FieldFXRate         = "rate"
	refSeriesTimeFrame  = "1d"
	refSeriesReadEndMS  = int64(7258118400000) // 2200-01-01: upper bound of "everything stored"
	refSeriesDayMS      = int64(86_400_000)
	fxSymbolSeparator   = "/"
	fxCursorUnset       = int64(-1)
	fxDefaultLoadFromMS = int64(0)
)

// NewFXRateSeriesInfo is the series of FX rates.
func NewFXRateSeriesInfo() *orm.SeriesInfo {
	return orm.NewSeriesInfo(SeriesSourceFXRate, refSeriesTimeFrame, []orm.SeriesField{{Name: FieldFXRate, Type: "float"}})
}

// FXInstrument is the custom instrument that carries the rate of a currency pair: scope ScopeCustom, symbol
// "BASE/QUOTE". Register it with Catalog.Register to get its sid.
func FXInstrument(base, quote string) *orm.Instrument {
	return &orm.Instrument{Scope: orm.ScopeCustom, Symbol: base + fxSymbolSeparator + quote, Asset: banexg.AssetForex, Kind: orm.KindSpot,
		Base: base, Quote: quote, Settle: quote}
}

// FixedRate is the rate of the configured fixed rates (config fx_rates, keys "BASE/QUOTE"): the pair itself, else
// its inverse. The engine consults them before any price or stored rate.
func FixedRate(fixed map[string]float64, from, to string) (float64, bool) {
	if r, ok := fixed[from+fxSymbolSeparator+to]; ok && r > 0 {
		return r, true
	}
	if r, ok := fixed[to+fxSymbolSeparator+from]; ok && r > 0 {
		return 1 / r, true
	}
	return 0, false
}

// FXRateFunc is the function form of an FX provider: the value of one unit of `from` in `to` as of tsMS, and
// whether a rate is known. Consumers that only convert amounts depend on this type, not on FXRates:
//
//	var fx orm.FXRateFunc = rates.Rate
type FXRateFunc = func(from, to string, tsMS int64) (rate float64, ok bool)

// FXPoint is a rate that is known from TimeMS on.
type FXPoint struct {
	TimeMS int64
	Rate   float64
}

// FXLoader returns every stored rate of base/quote, ascending by time. No rates is (nil, nil).
type FXLoader func(ctx context.Context, base, quote string) ([]FXPoint, error)

// FXOptions configures an FXRates.
type FXOptions struct {
	// Base is the currency conversions are triangulated through first ("USD"); "" = no triangulation through it.
	Base string
	// Pivots are further currencies tried in order after Base.
	Pivots []string
	// MaxStaleMS rejects a rate older than this at the time asked for; 0 = any age.
	MaxStaleMS int64
	// Aliases maps a currency to the currency it is valued as (a stablecoin to its peg). Empty by default.
	Aliases map[string]string
	// Loader reads the rates of a pair on first use and on Refresh. nil: only rates given with Set are known.
	Loader FXLoader
}

type fxPair struct{ base, quote string }

// fxSeries is the immutable rate history of one pair. cursor remembers the position of the last lookup: a
// back-test asks in time order, so the next answer is at the cursor or right after it.
type fxSeries struct {
	times  []int64
	rates  []float64
	cursor atomic.Int64
}

func newFXSeries(points []FXPoint) *fxSeries {
	s := &fxSeries{}
	s.cursor.Store(fxCursorUnset)
	clean := make([]FXPoint, 0, len(points))
	for _, p := range points {
		if p.Rate > 0 && !math.IsInf(p.Rate, 0) {
			clean = append(clean, p)
		}
	}
	sort.SliceStable(clean, func(i, j int) bool { return clean[i].TimeMS < clean[j].TimeMS })
	for _, p := range clean {
		if n := len(s.times); n > 0 && s.times[n-1] == p.TimeMS {
			s.rates[n-1] = p.Rate // of several rates at one time the last given wins
			continue
		}
		s.times = append(s.times, p.TimeMS)
		s.rates = append(s.rates, p.Rate)
	}
	return s
}

// At returns the newest rate with time <= tsMS that is not older than maxStale (0: any age).
func (s *fxSeries) At(tsMS, maxStale int64) (float64, bool) {
	rate, _, ok := s.lookup(tsMS, maxStale)
	return rate, ok
}

// lookup is At that also returns the time the rate is known from.
func (s *fxSeries) lookup(tsMS, maxStale int64) (rate float64, knownMS int64, ok bool) {
	n := len(s.times)
	if n == 0 || tsMS < s.times[0] {
		return 0, 0, false
	}
	i := int(s.cursor.Load())
	switch {
	case i >= 0 && i < n && s.times[i] <= tsMS && (i+1 == n || s.times[i+1] > tsMS):
	case i >= 0 && i+1 < n && s.times[i+1] <= tsMS && (i+2 == n || s.times[i+2] > tsMS):
		i++
		s.cursor.Store(int64(i))
	default:
		lo, hi := 0, n
		for lo < hi {
			m := int(uint(lo+hi) >> 1)
			if s.times[m] <= tsMS {
				lo = m + 1
			} else {
				hi = m
			}
		}
		i = lo - 1
		s.cursor.Store(int64(i))
	}
	if maxStale > 0 && tsMS-s.times[i] > maxStale {
		return 0, 0, false
	}
	return s.rates[i], s.times[i], true
}

// FXRates is a concurrency-safe, in-memory FX provider. Pairs are loaded on first use and kept (a pair without
// rates is remembered as empty until Refresh); lookups of loaded pairs take no lock and do not allocate.
type FXRates struct {
	opts   FXOptions
	pivots []string
	table  atomic.Pointer[map[fxPair]*fxSeries]
	mu     sync.Mutex // writers of table
	ctx    context.Context
}

// NewFXRates builds a provider whose lazy loads of a pair history run under ctx.
func NewFXRates(ctx context.Context, opts FXOptions) *FXRates {
	r := &FXRates{opts: opts, ctx: ctx}
	for _, cur := range append([]string{opts.Base}, opts.Pivots...) {
		if cur = r.canon(cur); cur != "" && !containsString(r.pivots, cur) {
			r.pivots = append(r.pivots, cur)
		}
	}
	empty := map[fxPair]*fxSeries{}
	r.table.Store(&empty)
	return r
}

func containsString(list []string, v string) bool {
	for _, item := range list {
		if item == v {
			return true
		}
	}
	return false
}

func (r *FXRates) canon(cur string) string {
	if alias, ok := r.opts.Aliases[cur]; ok && alias != "" {
		return alias
	}
	return cur
}

// series returns the loaded history of a pair, loading it on first use.
func (r *FXRates) series(base, quote string) *fxSeries {
	key := fxPair{base, quote}
	if s, ok := (*r.table.Load())[key]; ok {
		return s
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old := *r.table.Load()
	if s, ok := old[key]; ok {
		return s
	}
	var points []FXPoint
	if r.opts.Loader != nil {
		// A failed load is not remembered: the next lookup tries again.
		loaded, err := r.opts.Loader(r.ctx, base, quote)
		if err != nil {
			return nil
		}
		points = loaded
	}
	s := newFXSeries(points)
	r.swapLocked(old, key, s)
	return s
}

func (r *FXRates) swapLocked(old map[fxPair]*fxSeries, key fxPair, s *fxSeries) {
	next := make(map[fxPair]*fxSeries, len(old)+1)
	for k, v := range old {
		next[k] = v
	}
	next[key] = s
	r.table.Store(&next)
}

// FXLeg is one step of a conversion: the stored pair it read, whether it was read inverted (1 / rate), the
// stored rate and the time that rate is known from.
type FXLeg struct {
	Pair    string  `json:"pair"` // the stored pair BASE/QUOTE
	Inverse bool    `json:"inverse"`
	Stored  float64 `json:"stored_rate"`
	KnownMS int64   `json:"known_ms"`
	Used    float64 `json:"rate"` // the rate this step contributes (1 / Stored when Inverse)
	From    string  `json:"from"`
	To      string  `json:"to"`
}

// FXTrace records the steps Rate takes; pass one to Explain.
type FXTrace struct {
	Legs []FXLeg
}

// leg is the rate of a pair as-of tsMS from its own history or from the inverse pair's. A non-nil trace gets the
// step appended.
func (r *FXRates) leg(from, to string, tsMS int64, tr *FXTrace) (float64, bool) {
	if from == to {
		return 1, true
	}
	if s := r.series(from, to); s != nil {
		if rate, known, ok := s.lookup(tsMS, r.opts.MaxStaleMS); ok {
			if tr != nil {
				tr.Legs = append(tr.Legs, FXLeg{Pair: from + fxSymbolSeparator + to, Stored: rate, KnownMS: known, Used: rate, From: from, To: to})
			}
			return rate, true
		}
	}
	if s := r.series(to, from); s != nil {
		if rate, known, ok := s.lookup(tsMS, r.opts.MaxStaleMS); ok {
			if tr != nil {
				tr.Legs = append(tr.Legs, FXLeg{Pair: to + fxSymbolSeparator + from, Inverse: true, Stored: rate, KnownMS: known, Used: 1 / rate, From: from, To: to})
			}
			return 1 / rate, true
		}
	}
	return 0, false
}

// Rate returns the value of one unit of `from` in `to` as of tsMS: the newest rate known at or before tsMS.
// ok is false when no rate is known (or the newest is older than MaxStaleMS); the rate is then 0.
func (r *FXRates) Rate(from, to string, tsMS int64) (rate float64, ok bool) {
	return r.resolve(from, to, tsMS, nil)
}

// Explain is Rate that also reports the steps taken: none when from == to (or the canonical currencies are
// equal), one for a direct or inverse pair, two when it went through a pivot. It follows exactly the rule of Rate.
func (r *FXRates) Explain(from, to string, tsMS int64) (rate float64, tr FXTrace, ok bool) {
	rate, ok = r.resolve(from, to, tsMS, &tr)
	return rate, tr, ok
}

// Canon is the currency a currency is valued as (its alias, else itself).
func (r *FXRates) Canon(cur string) string {
	if r == nil {
		return cur
	}
	return r.canon(cur)
}

func (r *FXRates) resolve(from, to string, tsMS int64, tr *FXTrace) (rate float64, ok bool) {
	if r == nil || from == "" || to == "" {
		return 0, false
	}
	from, to = r.canon(from), r.canon(to)
	if rate, ok = r.leg(from, to, tsMS, tr); ok {
		return rate, true
	}
	for _, pivot := range r.pivots {
		if pivot == from || pivot == to {
			continue
		}
		mark := 0
		if tr != nil {
			mark = len(tr.Legs)
		}
		first, ok := r.leg(from, pivot, tsMS, tr)
		if !ok {
			continue
		}
		if second, ok := r.leg(pivot, to, tsMS, tr); ok {
			return first * second, true
		}
		if tr != nil {
			tr.Legs = tr.Legs[:mark]
		}
	}
	return 0, false
}

// Convert returns amount of `from` valued in `to` as of tsMS.
func (r *FXRates) Convert(amount float64, from, to string, tsMS int64) (float64, bool) {
	rate, ok := r.Rate(from, to, tsMS)
	return amount * rate, ok
}

// Func returns the provider as an FXRateFunc.
func (r *FXRates) Func() FXRateFunc { return r.Rate }

// Set replaces the history of a pair (rates in any order; non-positive rates are dropped).
func (r *FXRates) Set(base, quote string, points []FXPoint) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.swapLocked(*r.table.Load(), fxPair{r.canon(base), r.canon(quote)}, newFXSeries(points))
}

// Put adds one rate to a pair, for live updates between refreshes. A rate at a time that already has one
// replaces it.
func (r *FXRates) Put(base, quote string, tsMS int64, rate float64) {
	if !(rate > 0) || math.IsInf(rate, 0) {
		return
	}
	key := fxPair{r.canon(base), r.canon(quote)}
	r.series(key.base, key.quote) // the stored history first: a pair that was never asked for is loaded now
	r.mu.Lock()
	defer r.mu.Unlock()
	old := *r.table.Load()
	points := []FXPoint{{TimeMS: tsMS, Rate: rate}}
	if cur := old[key]; cur != nil {
		points = make([]FXPoint, 0, len(cur.times)+1)
		for i, t := range cur.times {
			points = append(points, FXPoint{TimeMS: t, Rate: cur.rates[i]})
		}
		points = append(points, FXPoint{TimeMS: tsMS, Rate: rate})
	}
	r.swapLocked(old, key, newFXSeries(points))
}

// Refresh reads every pair that was asked for again (also the ones that had no rates) and replaces the cache
// in one step. Lookups keep answering from the old copy meanwhile. Without a loader it does nothing. On an
// error the cache is unchanged.
func (r *FXRates) Refresh(ctx context.Context) error {
	if r == nil || r.opts.Loader == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	old := *r.table.Load()
	next := make(map[fxPair]*fxSeries, len(old))
	for key := range old {
		points, err := r.opts.Loader(ctx, key.base, key.quote)
		if err != nil {
			return err
		}
		next[key] = newFXSeries(points)
	}
	r.table.Store(&next)
	return nil
}

// Pairs returns the loaded pairs that have rates, as "BASE/QUOTE", ascending.
func (r *FXRates) Pairs() []string {
	var out []string
	for key, s := range *r.table.Load() {
		if len(s.times) > 0 {
			out = append(out, key.base+fxSymbolSeparator+key.quote)
		}
	}
	sort.Strings(out)
	return out
}

// FXStoreOptions configures NewFXStoreLoader.
type FXStoreOptions struct {
	// Bars supplies the rates of a pair that has no fx_rate rows, from another stored series: usually the daily
	// closes of an instrument BASE/QUOTE that a configured market lists (see FXBarPoints). nil: fx_rate only.
	Bars FXLoader
	// ReadOnly reads without creating the series table (a read-only handle cannot). A missing table or a pair
	// without an instrument is then no rates.
	ReadOnly bool
}

// FXPairLookup returns the custom instrument BASE/QUOTE (see FXInstrument), nil when it is not registered.
type FXPairLookup func(ctx context.Context, base, quote string) (*orm.Instrument, error)

// NewFXStoreLoader reads rates from storage. Precedence per pair: the fx_rate series of the custom instrument
// "BASE/QUOTE" of catalog; only when that has no row at all, opts.Bars. The two are never mixed for one pair,
// so a pair's history comes from one source.
func NewFXStoreLoader(store *ormSeries.SeriesStore, catalog *ormCatalog.Catalog, opts FXStoreOptions) FXLoader {
	if catalog == nil {
		return NewFXLoader(store, nil, opts)
	}
	return NewFXLoader(store, func(_ context.Context, base, quote string) (*orm.Instrument, error) {
		return catalog.Get(orm.ScopeCustom, base+fxSymbolSeparator+quote), nil
	}, opts)
}

// NewFXLoader is NewFXStoreLoader with the pair instrument supplied by lookup (a database read instead of a
// loaded catalog). The precedence and the row-to-rate rule (FXSeriesPoints) are the same, so every consumer of
// stored rates sees the same history.
func NewFXLoader(store *ormSeries.SeriesStore, lookup FXPairLookup, opts FXStoreOptions) FXLoader {
	info := NewFXRateSeriesInfo()
	var ensured sync.Once
	var ensureErr *errs.Error
	return func(ctx context.Context, base, quote string) ([]FXPoint, error) {
		if store == nil || lookup == nil {
			return nil, errs.NewMsg(core.ErrBadConfig, "fx loader needs a series store and a catalog")
		}
		var points []FXPoint
		ins, err := lookup(ctx, base, quote)
		if err != nil {
			return nil, err
		}
		if ins != nil {
			if !opts.ReadOnly {
				ensured.Do(func() { ensureErr = store.Ensure(ctx, info) })
				if ensureErr != nil {
					return nil, ensureErr
				}
			}
			rows, rerr := store.Read(ctx, info, ins, fxDefaultLoadFromMS, refSeriesReadEndMS, 0)
			if rerr != nil {
				if opts.ReadOnly && ormstorage.KindOf(rerr) == orm.ErrSchema {
					return nil, nil // the table was never created: no rates
				}
				return nil, rerr
			}
			points = FXSeriesPoints(rows, FieldFXRate)
		}
		if len(points) == 0 && opts.Bars != nil {
			return opts.Bars(ctx, base, quote)
		}
		return points, nil
	}
}

// FXSeriesPoints turns series rows into rates: the value of field, known from the end of the row (the start
// when the row has no end).
func FXSeriesPoints(rows []*orm.DataSeries, field string) []FXPoint {
	points := make([]FXPoint, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		rate, ok := row.FloatValueDefault(field)
		if !ok || !(rate > 0) {
			continue
		}
		at := row.EndMS
		if at <= row.TimeMS {
			at = row.TimeMS
		}
		points = append(points, FXPoint{TimeMS: at, Rate: rate})
	}
	return points
}

// FXBarPoints turns stored bars of an instrument BASE/QUOTE into rates: each close, known from the end of its bar.
func FXBarPoints(bars []*orm.DataSeries) []FXPoint { return FXSeriesPoints(bars, "close") }
