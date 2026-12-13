package refdata

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"sort"
	"strings"

	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/series"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Reference series that are ordinary series (SeriesInfo + SeriesStore, rows are DataSeries.Values):
//
//	yield_curve  one row per curve and day, keyed by the custom instrument of the curve (YieldCurveInstrument)
//	swap_rate    overnight financing of a forex/CFD instrument, keyed by the venue's instrument
//	fx_rate      the rate of a currency pair, keyed by the custom instrument "BASE/QUOTE" (refseries_fx.go)
//
// All three are daily (timeframe 1d): a row starts at the UTC day (or the vendor's bar time) of the observation
// and ends one day later, and it is usable from its end.
//
// Daily settlement prices and open interest of dated futures are not a series of their own: they are the
// settle / pre_settle / oi columns of the bar_future_* tables, filled from banexg.SettlementFetcher while bars
// are downloaded (bar_enrich.go), and read with the bars.
const (
	SeriesSourceYieldCurve = "yield_curve"
	SeriesSourceSwapRate   = "swap_rate"

	// FieldCurveTenors holds every tenor of a curve as published, a JSON object {"1M":0.0532,"10Y":0.0421}.
	FieldCurveTenors = "tenors"
	FieldSwapLong    = "long"
	FieldSwapShort   = "short"

	// refSeriesLookbackMS is how far before the stored end a sync asks again: vendors publish a day late and
	// correct the last days, and writing a row again is an upsert.
	refSeriesLookbackMS = 7 * refSeriesDayMS
)

// yieldCurveTenors are the tenors with a column of their own. Sources name tenors differently and add or drop
// some over the years (the 20-year and 30-year Treasury were suspended for years, 4M and 1.5M are recent): the
// standard tenors get a typed column each so SQL, factors and strategies can read them directly, and the
// complete curve as published is kept in one JSON column, so no tenor is lost and no migration is needed when a
// source adds one.
var yieldCurveTenors = []string{"1M", "3M", "6M", "1Y", "2Y", "3Y", "5Y", "7Y", "10Y", "20Y", "30Y"}

// YieldCurveTenors returns the tenors that have a column of their own, shortest first.
func YieldCurveTenors() []string { return append([]string(nil), yieldCurveTenors...) }

// YieldCurveField is the column of a standard tenor: "10Y" -> "y10y". ok is false for any other tenor (read it
// from FieldCurveTenors with YieldCurveOf).
func YieldCurveField(tenor string) (field string, ok bool) {
	tenor = strings.ToUpper(strings.TrimSpace(tenor))
	for _, std := range yieldCurveTenors {
		if std == tenor {
			return "y" + strings.ToLower(std), true
		}
	}
	return "", false
}

// NewYieldCurveSeriesInfo is the series of daily yield curves: yields in decimal (0.045 = 4.5%).
func NewYieldCurveSeriesInfo() *orm.SeriesInfo {
	fields := make([]orm.SeriesField, 0, len(yieldCurveTenors)+1)
	for _, tenor := range yieldCurveTenors {
		name, _ := YieldCurveField(tenor)
		fields = append(fields, orm.SeriesField{Name: name, Type: "float"})
	}
	fields = append(fields, orm.SeriesField{Name: FieldCurveTenors, Type: "json"})
	return orm.NewSeriesInfo(SeriesSourceYieldCurve, refSeriesTimeFrame, fields)
}

// NewSwapRateSeriesInfo is the series of overnight financing rates: annualized rates of position value for
// long and short positions, positive = the account receives.
func NewSwapRateSeriesInfo() *orm.SeriesInfo {
	return orm.NewSeriesInfo(SeriesSourceSwapRate, refSeriesTimeFrame, []orm.SeriesField{
		{Name: FieldSwapLong, Type: "float"}, {Name: FieldSwapShort, Type: "float"},
	})
}

// YieldCurveInstrument is the custom instrument that carries a yield curve: scope ScopeCustom, symbol
// "YC:<source>:<curve>". source is the id of the venue that publishes the curve (kept in Product, it is how the
// downloader finds the venue), curve the name the venue knows it by, currency the currency of the yields.
// Register it with Catalog.Register to get its sid.
func YieldCurveInstrument(source, curve, currency string) *orm.Instrument {
	return &orm.Instrument{Scope: orm.ScopeCustom, Symbol: "YC:" + source + ":" + curve, Asset: banexg.AssetBond, Kind: orm.KindSpot,
		Product: source, Base: curve, Quote: currency, Settle: currency}
}

// YieldCurveRecords turns curves into series rows of sid with startMS <= time < endMS, ascending.
func YieldCurveRecords(sid int32, curves []*banexg.YieldCurve, startMS, endMS int64) []*orm.DataRecord {
	out := make([]*orm.DataRecord, 0, len(curves))
	for _, curve := range curves {
		if curve == nil || curve.Time < startMS || curve.Time >= endMS || len(curve.Yields) == 0 {
			continue
		}
		all := make(map[string]float64, len(curve.Yields))
		values := make(map[string]any, len(yieldCurveTenors)+1)
		for tenor, yield := range curve.Yields {
			if math.IsNaN(yield) || math.IsInf(yield, 0) {
				continue
			}
			tenor = strings.ToUpper(strings.TrimSpace(tenor))
			all[tenor] = yield
			if field, ok := YieldCurveField(tenor); ok {
				values[field] = yield
			}
		}
		if len(all) == 0 {
			continue
		}
		raw, _ := json.Marshal(all) // map keys are sorted: the stored text is stable
		values[FieldCurveTenors] = string(raw)
		out = append(out, &orm.DataRecord{Sid: sid, TimeMS: curve.Time, EndMS: curve.Time + refSeriesDayMS, Closed: true, Values: values})
	}
	return sortDedupRecords(out)
}

// sortDedupRecords sorts rows by time; of several rows at one time the last wins.
func sortDedupRecords(rows []*orm.DataRecord) []*orm.DataRecord {
	sort.SliceStable(rows, func(i, j int) bool { return rows[i].TimeMS < rows[j].TimeMS })
	out := rows[:0]
	for _, row := range rows {
		if n := len(out); n > 0 && out[n-1].TimeMS == row.TimeMS {
			out[n-1] = row
			continue
		}
		out = append(out, row)
	}
	return out
}

// YieldCurveOf returns every tenor of a stored curve row (tenor -> yield in decimal), also the ones without a
// column of their own.
func YieldCurveOf(row *orm.DataSeries) (map[string]float64, error) {
	if row == nil {
		return nil, fmt.Errorf("yield curve row is nil")
	}
	out := make(map[string]float64)
	switch raw := row.Values[FieldCurveTenors].(type) {
	case string:
		if err := json.Unmarshal([]byte(raw), &out); err != nil {
			return nil, err
		}
	case []byte:
		if err := json.Unmarshal(raw, &out); err != nil {
			return nil, err
		}
	case map[string]float64:
		for tenor, yield := range raw {
			out[tenor] = yield
		}
	case map[string]any:
		for tenor, yield := range raw {
			if v, ok := yield.(float64); ok {
				out[tenor] = v
			}
		}
	}
	for _, tenor := range yieldCurveTenors {
		field, _ := YieldCurveField(tenor)
		if v, ok := row.FloatValueDefault(field); ok {
			if _, has := out[tenor]; !has {
				out[tenor] = v
			}
		}
	}
	return out, nil
}

// FetchYieldCurveRecords downloads the curve of ins (a YieldCurveInstrument) with startMS <= time < endMS from a
// venue with banexg.YieldCurveFetcher.
func FetchYieldCurveRecords(exchange banexg.Venue, ins *orm.Instrument, startMS, endMS int64) ([]*orm.DataRecord, *errs.Error) {
	if ins == nil || ins.ID <= 0 || ins.Base == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "yield curve: a registered curve instrument is required")
	}
	fetcher, err := exgvenue.Require[banexg.YieldCurveFetcher](exchange)
	if err != nil {
		return nil, err
	}
	// since <= 0 means "the latest few" to a venue, so the start of the epoch is asked for as 1.
	curves, err := fetcher.FetchYieldCurves(ins.Base, max(startMS, 1), 0, nil)
	if err != nil {
		return nil, err
	}
	return YieldCurveRecords(ins.ID, curves, startMS, endMS), nil
}

// FetchFXRateRecords downloads the daily closes of symbol (the venue's instrument that prices the pair of ins)
// with startMS <= bar time and bar end <= endMS, as fx_rate rows of ins (an FXInstrument). Unfinished bars are
// left out.
func FetchFXRateRecords(exchange banexg.Venue, symbol string, ins *orm.Instrument, startMS, endMS int64) ([]*orm.DataRecord, *errs.Error) {
	if ins == nil || ins.ID <= 0 || symbol == "" {
		return nil, errs.NewMsg(errs.CodeParamRequired, "fx rate: a registered pair instrument and a venue symbol are required")
	}
	if exchange == nil {
		return nil, errs.NewMsg(errs.CodeParamRequired, "fx rate: a venue is required")
	}
	fetcher, err := exgvenue.Require[banexg.OHLCVFetcher](exchange)
	if err != nil {
		return nil, err
	}
	var out []*orm.DataRecord
	since := max(startMS, 1)
	for since < endMS {
		bars, err := fetcher.FetchOHLCV(symbol, refSeriesTimeFrame, since, 1000, map[string]interface{}{banexg.ParamUntil: endMS})
		if err != nil {
			return nil, err
		}
		next := since
		for _, bar := range bars {
			if bar == nil || bar.Time < since {
				continue
			}
			next = max(next, bar.Time+refSeriesDayMS)
			if bar.Time+refSeriesDayMS > endMS || !(bar.Close > 0) || math.IsInf(bar.Close, 0) {
				continue
			}
			out = append(out, &orm.DataRecord{Sid: ins.ID, TimeMS: bar.Time, EndMS: bar.Time + refSeriesDayMS, Closed: true,
				Values: map[string]any{FieldFXRate: bar.Close}})
		}
		if next == since {
			break
		}
		since = next
	}
	return sortDedupRecords(out), nil
}

// FetchSwapRateRecords downloads the current overnight financing rates of instruments from a venue with
// banexg.SwapRateFetcher: one row per instrument for the UTC day of nowMS. The capability publishes current
// rates only, so history accumulates from the syncs; several syncs on one day keep the last.
func FetchSwapRateRecords(exchange banexg.Venue, instruments []*orm.Instrument, nowMS int64) (map[int32]*orm.DataRecord, *errs.Error) {
	fetcher, err := exgvenue.Require[banexg.SwapRateFetcher](exchange)
	if err != nil {
		return nil, err
	}
	bySymbol := make(map[string]*orm.Instrument, len(instruments))
	symbols := make([]string, 0, len(instruments))
	for _, ins := range instruments {
		if ins != nil && ins.ID > 0 && ins.Symbol != "" && bySymbol[ins.Symbol] == nil {
			bySymbol[ins.Symbol] = ins
			symbols = append(symbols, ins.Symbol)
		}
	}
	if len(symbols) == 0 {
		return nil, nil
	}
	sort.Strings(symbols)
	rates, err := fetcher.FetchSwapRates(symbols, nil)
	if err != nil {
		return nil, err
	}
	day := nowMS - nowMS%refSeriesDayMS
	out := make(map[int32]*orm.DataRecord, len(rates))
	for _, rate := range rates {
		if rate == nil || math.IsNaN(rate.Long) || math.IsNaN(rate.Short) || math.IsInf(rate.Long, 0) || math.IsInf(rate.Short, 0) {
			continue
		}
		if ins := bySymbol[rate.Symbol]; ins != nil {
			out[ins.ID] = &orm.DataRecord{Sid: ins.ID, TimeMS: day, EndMS: day + refSeriesDayMS, Closed: true,
				Values: map[string]any{FieldSwapLong: rate.Long, FieldSwapShort: rate.Short}}
		}
	}
	return out, nil
}

// SyncRefSeries extends a daily reference series of ins up to endMS and returns how many rows were written.
// It is incremental, the stored coverage of the series being the watermark:
//
//   - the tail [end of the stored data - 7 days, endMS) is asked for on every sync (rows written again are
//     upserts) and only the days that have rows are recorded as covered, so a day the vendor publishes late is
//     picked up by a later sync;
//   - before the tail, only the parts of [startMS, tail) that were never asked for are fetched, and they are
//     recorded as answered whether or not the vendor had rows (history before a source's first day is asked
//     for once).
func SyncRefSeries(ctx context.Context, store *series.SeriesStore, info *orm.SeriesInfo, ins *orm.Instrument, startMS, endMS int64,
	fetch func(sinceMS, untilMS int64) ([]*orm.DataRecord, *errs.Error)) (int, *errs.Error) {
	if store == nil || ins == nil || ins.ID <= 0 || fetch == nil {
		return 0, errs.NewMsg(core.ErrBadConfig, "sync %s: a series store, a registered instrument and a fetcher are required", info.Name)
	}
	if startMS >= endMS {
		return 0, nil
	}
	if err := store.Ensure(ctx, info); err != nil {
		return 0, err
	}
	_, covEnd, err := store.Coverage(ctx, info, ins)
	if err != nil {
		return 0, err
	}
	tail, written := startMS, 0
	if covEnd > 0 {
		tail = min(max(startMS, covEnd-refSeriesLookbackMS), endMS)
	}
	if tail > startMS {
		gaps, err := store.Missing(ctx, info, ins, startMS, tail)
		if err != nil {
			return 0, err
		}
		for _, gap := range gaps {
			rows, err := fetch(gap.Start, gap.Stop)
			if err != nil {
				return written, err
			}
			rows = recordsInRange(rows, gap.Start, gap.Stop)
			if len(rows) > 0 {
				if err := store.WriteBatch(ctx, info, ins, rows); err != nil {
					return written, err
				}
				written += len(rows)
			}
			if err := store.UpdateCoverage(ctx, info, ins, gap.Start, gap.Stop, rows); err != nil {
				return written, err
			}
		}
	}
	if tail >= endMS {
		return written, nil
	}
	rows, err := fetch(tail, endMS)
	if err != nil {
		return written, err
	}
	if rows = recordsInRange(rows, tail, endMS); len(rows) == 0 {
		return written, nil
	}
	if err := store.WriteBatch(ctx, info, ins, rows); err != nil {
		return written, err
	}
	written += len(rows)
	if covEnd == 0 && rows[0].TimeMS > tail {
		// first sync: the source has nothing before its first row
		if err := store.UpdateCoverage(ctx, info, ins, tail, rows[0].TimeMS, nil); err != nil {
			return written, err
		}
	}
	return written, nil
}

// recordsInRange keeps the rows with startMS <= time < endMS.
func recordsInRange(rows []*orm.DataRecord, startMS, endMS int64) []*orm.DataRecord {
	out := make([]*orm.DataRecord, 0, len(rows))
	for _, row := range rows {
		if row != nil && row.TimeMS >= startMS && row.TimeMS < endMS {
			out = append(out, row)
		}
	}
	return out
}

// SyncYieldCurve extends the stored curve of ins (a YieldCurveInstrument) from its venue up to endMS.
func SyncYieldCurve(ctx context.Context, store *series.SeriesStore, exchange banexg.Venue, ins *orm.Instrument, startMS, endMS int64) (int, *errs.Error) {
	return SyncRefSeries(ctx, store, NewYieldCurveSeriesInfo(), ins, startMS, endMS, func(since, until int64) ([]*orm.DataRecord, *errs.Error) {
		return FetchYieldCurveRecords(exchange, ins, since, until)
	})
}

// SyncFXRates extends the stored rates of ins (an FXInstrument) from the daily closes of the venue's instrument
// symbol up to endMS.
func SyncFXRates(ctx context.Context, store *series.SeriesStore, exchange banexg.Venue, symbol string, ins *orm.Instrument, startMS, endMS int64) (int, *errs.Error) {
	return SyncRefSeries(ctx, store, NewFXRateSeriesInfo(), ins, startMS, endMS, func(since, until int64) ([]*orm.DataRecord, *errs.Error) {
		return FetchFXRateRecords(exchange, symbol, ins, since, until)
	})
}

// SyncSwapRates stores the current overnight financing rates of instruments and returns how many rows were
// written.
func SyncSwapRates(ctx context.Context, store *series.SeriesStore, exchange banexg.Venue, instruments []*orm.Instrument, nowMS int64) (int, *errs.Error) {
	if store == nil {
		return 0, errs.NewMsg(core.ErrBadConfig, "sync swap rates: a series store is required")
	}
	rows, err := FetchSwapRateRecords(exchange, instruments, nowMS)
	return writeFetchedRecords(ctx, store, NewSwapRateSeriesInfo(), instruments, rows, err)
}

// writeFetchedRecords stores the one record per instrument a venue fetch returned (rows by sid; fetchErr is the
// fetch's own error) into the series of info, creating the series first, and returns how many instruments were
// written. A fetch error or an empty result writes nothing.
func writeFetchedRecords(ctx context.Context, store *series.SeriesStore, info *orm.SeriesInfo, instruments []*orm.Instrument,
	rows map[int32]*orm.DataRecord, fetchErr *errs.Error) (int, *errs.Error) {
	if fetchErr != nil || len(rows) == 0 {
		return 0, fetchErr
	}
	if err := store.Ensure(ctx, info); err != nil {
		return 0, err
	}
	written := 0
	for _, ins := range instruments {
		if ins == nil || rows[ins.ID] == nil {
			continue
		}
		if err := store.WriteBatch(ctx, info, ins, []*orm.DataRecord{rows[ins.ID]}); err != nil {
			return written, err
		}
		delete(rows, ins.ID)
		written++
	}
	return written, nil
}
