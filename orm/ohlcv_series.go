package orm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func KLinesToSeries(exs *Instrument, tf string, bars []*banexg.Kline, adj *AdjInfo, isWarmUp, closed bool) []*DataSeries {
	rows := make([]*DataSeries, 0, len(bars))
	for _, bar := range bars {
		if row := NewDataSeriesFromKline(exs, tf, bar, adj, isWarmUp, closed); row != nil {
			rows = append(rows, row)
		}
	}
	return rows
}

// SeriesToKLines projects OHLCV-shaped series into the legacy Kline boundary.
// It fails on the first invalid row and does not silently drop data.
func SeriesToKLines(rows []*DataSeries, exs *Instrument) ([]*banexg.Kline, error) {
	klines := make([]*banexg.Kline, len(rows))
	values := make([]banexg.Kline, len(rows))
	for i, row := range rows {
		_, fields, err := row.resolveOHLCV(exs)
		if err != nil {
			return nil, err
		}
		values[i] = fields.klineValue(row.TimeMS)
		klines[i] = &values[i]
	}
	return klines, nil
}

func (evt *DataSeries) BatchTimeMS() int64 {
	if evt == nil {
		return 0
	}
	return evt.TimeMS
}

// resampleOHLCVSeries preserves the K-line-specific aggregation contract while
// keeping the query and feeder paths in DataSeries form.
func resampleOHLCVSeries(state *Catalog, exs *Instrument, tf string, rows, prev []*DataSeries, toTFMS int64,
	preFire float64, fromTFMS int64, cal *calendar.Calendar, isWarmUp bool) ([]*DataSeries, bool, error) {
	if len(rows) == 0 {
		return nil, false, nil
	}
	shiftMS := int64(float64(toTFMS) * preFire)
	if fromTFMS == 0 && len(rows) >= 2 {
		fromTFMS = rows[len(rows)-1].TimeMS - rows[len(rows)-2].TimeMS
	}
	aggNum, cacheNum := 0, 0
	if fromTFMS > 0 {
		aggNum = int(toTFMS / fromTFMS)
		cacheNum = len(rows)/max(aggNum, 1) + 3
		if !cal.Full() {
			// A session bar holds fewer source bars than its nominal length: learn the count from the data.
			aggNum = 0
		}
	}
	result := make([]*DataSeries, 0, cacheNum+len(prev))
	var big *DataSeries
	var bucketRows []*DataSeries
	if len(prev) > 0 {
		result = append(result, prev[:len(prev)-1]...)
		var err error
		big, err = cloneOHLCVSeries(state, prev[len(prev)-1], exs, tf, toTFMS, isWarmUp)
		if err != nil {
			return nil, false, err
		}
		bucketRows = aggregationRows(prev[len(prev)-1])
	}
	aggCnt := len(bucketRows)
	flushExtra := func() error {
		if big == nil || len(bucketRows) == 0 {
			return nil
		}
		return mergeOHLCVExtraFields(big, bucketRows[0], bucketRows)
	}
	for _, row := range rows {
		if row == nil {
			return nil, false, fmt.Errorf("series event is nil")
		}
		timeAlign, timeEnd := cal.Slot(toTFMS, shiftMS, row.TimeMS)
		if big != nil && big.TimeMS == timeAlign {
			bucketRows = append(bucketRows, row)
			if err := mergeOHLCVCore(big, row); err != nil {
				return nil, false, err
			}
			big.Closed = row.Closed
			aggCnt++
			continue
		}
		if aggCnt > aggNum {
			aggNum = aggCnt
		}
		if err := flushExtra(); err != nil {
			return nil, false, err
		}
		if keepOHLCVBucket(big, aggCnt, aggNum) {
			big.aggRows = nil
			result = append(result, big)
		}
		var err error
		big, err = cloneOHLCVSeries(state, row, exs, tf, toTFMS, isWarmUp)
		if err != nil {
			return nil, false, err
		}
		big.TimeMS = timeAlign
		big.EndMS = timeEnd
		bucketRows = []*DataSeries{row}
		aggCnt = 1
	}
	if err := flushExtra(); err != nil {
		return nil, false, err
	}
	if keepOHLCVBucket(big, aggCnt, aggNum) {
		big.aggRows = append([]*DataSeries(nil), bucketRows...)
		result = append(result, big)
	}
	lastFinished := false
	if fromTFMS > 0 && len(result) > 0 {
		lastFinished = cal.SlotDone(toTFMS, fromTFMS, shiftMS, rows[len(rows)-1].TimeMS, result[len(result)-1].TimeMS)
	}
	for i, row := range result {
		if i < len(result)-1 || lastFinished {
			row.aggRows = nil
		}
	}
	return result, lastFinished, nil
}

// OHLCVBucketStep reports where one source bar lands when it is aggregated into
// toTFMS buckets exactly as resampleOHLCVSeries does: bucketStart is the aligned
// start of the target bucket and finishes tells whether the bar closes that
// bucket. ok is false when the bar is not a valid OHLCV row, in which case the
// caller must take the regular resample path (which reports the error).
func OHLCVBucketStep(row *DataSeries, toTFMS int64, preFire float64, fromTFMS int64, cal *calendar.Calendar) (bucketStart int64, finishes, ok bool) {
	if row == nil || toTFMS <= 0 || fromTFMS <= 0 || validateOHLCVSeries(row) != nil {
		return 0, false, false
	}
	shiftMS := int64(float64(toTFMS) * preFire)
	bucketStart, _ = cal.Slot(toTFMS, shiftMS, row.TimeMS)
	return bucketStart, cal.SlotDone(toTFMS, fromTFMS, shiftMS, row.TimeMS, bucketStart), true
}

func cloneOHLCVSeries(state *Catalog, row *DataSeries, exs *Instrument, tf string, toTFMS int64, isWarmUp bool) (*DataSeries, error) {
	if row == nil {
		return nil, fmt.Errorf("series event is nil")
	}
	if err := validateOHLCVSeries(row); err != nil {
		return nil, errs.New(core.ErrInvalidBars, err)
	}
	cp := *row
	cp.Source = SeriesSourceKline
	cp.TimeFrame = tf
	cp.EndMS = cp.TimeMS + toTFMS
	cp.IsWarmUp = isWarmUp
	cp.Ins = resolveSeriesExSymbol(state, row, exs)
	if cp.Sid == 0 && cp.Ins != nil {
		cp.Sid = cp.Ins.ID
	}
	cp.Values = make(map[string]any, len(row.Values))
	for key, val := range row.Values {
		cp.Values[key] = val
	}
	// The caller (resampleOHLCVSeries) owns the bucket's source rows and assigns aggRows itself.
	cp.aggRows = nil
	return &cp, nil
}

func mergeOHLCVSeries(dst, src *DataSeries) error {
	return mergeOHLCVSeriesWithRows(dst, src, []*DataSeries{dst, src})
}

func mergeOHLCVSeriesWithRows(dst, src *DataSeries, rows []*DataSeries) error {
	if dst == nil {
		return errs.NewMsg(core.ErrInvalidBars, "series row is nil")
	}
	if src == nil {
		return errs.NewMsg(core.ErrInvalidBars, "series row is nil")
	}
	if err := validateOHLCVSeries(src); err != nil {
		return errs.New(core.ErrInvalidBars, err)
	}
	if dst.Values == nil {
		dst.Values = make(map[string]any)
	}
	if err := mergeOHLCVCore(dst, src); err != nil {
		return err
	}
	return mergeOHLCVExtraFields(dst, src, rows)
}

// mergeOHLCVCore updates the built-in OHLCV fields in one pass. Extension
// fields are intentionally handled separately so resampling can evaluate
// arbitrary aggregation functions once per bucket instead of once per row.
func mergeOHLCVCore(dst, src *DataSeries) error {
	if dst == nil || src == nil {
		return errs.NewMsg(core.ErrInvalidBars, "series row is nil")
	}
	// Reads the five required fields once, in the order validateOHLCVSeries checks them.
	srcOpen, err := src.FloatValue("open")
	if err != nil {
		return errs.New(core.ErrInvalidBars, err)
	}
	srcHigh, err := src.FloatValue("high")
	if err != nil {
		return errs.New(core.ErrInvalidBars, err)
	}
	srcLow, err := src.FloatValue("low")
	if err != nil {
		return errs.New(core.ErrInvalidBars, err)
	}
	srcClose, err := src.FloatValue("close")
	if err != nil {
		return errs.New(core.ErrInvalidBars, err)
	}
	srcVolume, err := src.FloatValue("volume")
	if err != nil {
		return errs.New(core.ErrInvalidBars, err)
	}
	if srcVolume <= 0 {
		return nil
	}
	dstVolume, valueErr := dst.VolumeValue()
	if valueErr != nil {
		return valueErr
	}
	if dstVolume == 0 {
		putFloat(dst.Values, src.Values, "open", srcOpen)
		putFloat(dst.Values, src.Values, "high", srcHigh)
		putFloat(dst.Values, src.Values, "low", srcLow)
	} else {
		dstHigh, valueErr := dst.HighValue()
		if valueErr != nil {
			return valueErr
		}
		dstLow, valueErr := dst.LowValue()
		if valueErr != nil {
			return valueErr
		}
		putFloat(dst.Values, src.Values, "high", max(dstHigh, srcHigh))
		putFloat(dst.Values, src.Values, "low", min(dstLow, srcLow))
	}
	putFloat(dst.Values, src.Values, "close", srcClose)
	dst.Values["volume"] = dstVolume + srcVolume
	ins := dst.Ins
	if ins == nil {
		ins = src.Ins
	}
	for _, field := range ins.BarFamily().extra {
		mergeBarField(dst.Values, src.Values, field)
	}
	return nil
}

// mergeBarField folds the value of one family column of a source bar into the bucket by the column's
// aggregation rule. A ZeroFill sum is always present (missing counts as zero); for every other column NULL and
// missing source values are skipped, so a bucket whose sources are all NULL stays NULL.
func mergeBarField(dst, src map[string]any, field *BarField) {
	name := field.Name
	if field.agg == barAggSum && field.ZeroFill {
		if field.Type == "int" {
			a, _ := seriesIntValueDefault(dst, name)
			b, _ := seriesIntValueDefault(src, name)
			dst[name] = a + b
		} else {
			a, _ := seriesFloatValueDefault(dst, name)
			b, _ := seriesFloatValueDefault(src, name)
			dst[name] = a + b
		}
		return
	}
	srcVal, ok := src[name]
	if !ok || srcVal == nil {
		return
	}
	dstVal := dst[name]
	switch field.agg {
	case barAggLast:
		dst[name] = srcVal
	case barAggFirst:
		if dstVal == nil {
			dst[name] = srcVal
		}
	case barAggSum, barAggMax, barAggMin:
		if dstVal == nil {
			dst[name] = srcVal
			return
		}
		if field.Type == "int" {
			a, _ := seriesIntValueDefault(dst, name)
			b, _ := seriesIntValueDefault(src, name)
			switch field.agg {
			case barAggSum:
				a += b
			case barAggMax:
				a = max(a, b)
			default:
				a = min(a, b)
			}
			dst[name] = a
			return
		}
		a, _ := seriesFloatValueDefault(dst, name)
		b, _ := seriesFloatValueDefault(src, name)
		switch field.agg {
		case barAggSum:
			a += b
		case barAggMax:
			a = max(a, b)
		default:
			a = min(a, b)
		}
		dst[name] = a
	}
}

// putFloat stores v under key without allocating when an identical float64
// box already exists: the destination keeps its value if it is bit-identical,
// otherwise the source's box is shared when it holds exactly v.
func putFloat(dst, src map[string]any, key string, v float64) {
	bits := math.Float64bits(v)
	if cur, ok := dst[key].(float64); ok && math.Float64bits(cur) == bits {
		return
	}
	if sv, ok := src[key].(float64); ok && math.Float64bits(sv) == bits {
		dst[key] = src[key]
		return
	}
	dst[key] = v
}

func mergeOHLCVExtraFields(dst, src *DataSeries, rows []*DataSeries) error {
	ins := dst.Ins
	if ins == nil {
		ins = src.Ins
	}
	fam := ins.BarFamily()
	hasExtra := false
	for _, row := range rows {
		if row == nil {
			continue
		}
		for key := range row.Values {
			if !fam.reserved(key) {
				hasExtra = true
				break
			}
		}
		if hasExtra {
			break
		}
	}
	if !hasExtra {
		return nil
	}
	seriesRows := make([]*DataSeries, 0, len(rows))
	dataRows := make([]*DataRecord, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		seriesRows = append(seriesRows, row)
		dataRows = append(dataRows, SeriesToRecord(row))
	}
	if len(seriesRows) == 0 {
		return nil
	}

	info := NewSeriesInfo(SeriesSourceKline, dst.TimeFrame, nil)
	exs := ResolveSeriesExSymbol(dst, src.Ins)
	for _, field := range inferSeriesFields(seriesRows) {
		if fam.reserved(field.Name) {
			continue
		}
		fn, ok := GetAggRuleFunc(seriesAggRule(info, exs, field.Name))
		if !ok {
			fn, ok = GetAggRuleFunc("last")
		}
		if !ok {
			return fmt.Errorf("aggregation rule for series field %q is unavailable", field.Name)
		}
		value, err := fn(dataRows, field)
		if err != nil {
			return err
		}
		dst.Values[field.Name] = value
	}
	return nil
}

func keepOHLCVBucket(row *DataSeries, count, expected int) bool {
	if row == nil {
		return false
	}
	volume, err := row.VolumeValue()
	return err == nil && (volume > 0 || count*5 > expected)
}

// klineAggregateCoreFields are the columns the K-line aggregation needs on every
// source row: bucket validity (volume > 0) and the open/high/low/close merge
// depend on all of them, whatever subset the consumer projects.
var klineAggregateCoreFields = []string{"open", "high", "low", "close", "volume"}

// IsStoredKlineTimeframe reports whether the timeframe has its own physical table.
func IsStoredKlineTimeframe(timeframe string) bool {
	_, ok := aggMap[timeframe]
	return ok
}

// StoredKlineTimeframes lists the physically stored K-line timeframes in ascending order.
func StoredKlineTimeframes() []string {
	out := make([]string, 0, len(aggList))
	for _, agg := range aggList {
		out = append(out, agg.TimeFrame)
	}
	return out
}

// ValidateKlineTimeframe accepts the stored timeframes and every timeframe that a
// stored one divides exactly (queried by aggregation, the same rule as the
// time-series engine: queryHyper/getSubTf). Anything else is rejected with the
// supported set spelled out.
func ValidateKlineTimeframe(timeframe string) error {
	secs, err := utils2.TFToSecSafe(timeframe)
	if err != nil || secs <= 0 {
		return fmt.Errorf("invalid K-line timeframe %q", timeframe)
	}
	if IsStoredKlineTimeframe(timeframe) {
		return nil
	}
	if subTF, _ := getSubTf(timeframe); subTF != "" {
		return nil
	}
	return fmt.Errorf("K-line timeframe %q is neither stored (%s) nor an exact multiple of a stored one (aggregated at query time, e.g. 30m 2h 4h 8h 12h 3d)",
		timeframe, strings.Join(StoredKlineTimeframes(), ", "))
}

// aggregationQueryFields widens a projection with the aggregation core fields
// when the timeframe is built by aggregation. widened is true when the result
// carries columns the caller did not ask for (removed again after resampling).
func aggregationQueryFields(fam *BarFamily, timeframe string, fields []string) (query []string, widened bool) {
	fields = fam.ResolveFields(fields)
	if IsStoredKlineTimeframe(timeframe) {
		return fields, false
	}
	have := make(map[string]bool, len(fields))
	for _, f := range fields {
		have[f] = true
	}
	query = append([]string(nil), fields...)
	for _, f := range klineAggregateCoreFields {
		if !have[f] {
			query = append(query, f)
			widened = true
		}
	}
	return query, widened
}

// projectSeriesFields drops the helper columns added by aggregationQueryFields.
func projectSeriesFields(rows []*DataSeries, fields []string) {
	keep := make(map[string]bool, len(fields))
	for _, f := range fields {
		keep[f] = true
	}
	for _, row := range rows {
		if row == nil {
			continue
		}
		for key := range row.Values {
			if !keep[key] {
				delete(row.Values, key)
			}
		}
	}
}

func (q *Queries) QuerySeries(exs *Instrument, timeframe string, startMs, endMs int64, limit int, withUnFinish bool) ([]*DataSeries, *errs.Error) {
	return q.QuerySeriesFields(exs, timeframe, nil, startMs, endMs, limit, withUnFinish)
}

func (q *Queries) QuerySeriesFields(exs *Instrument, timeframe string, fields []string, startMs, endMs int64, limit int, withUnFinish bool) ([]*DataSeries, *errs.Error) {
	options, optionsErr := q.requireExplicitKlineRuntime()
	if optionsErr != nil {
		return nil, optionsErr
	}
	coverage := historicalCoverageForQueryWithOptions(exs.Symbol, options)
	if err := validateHistoricalCoverageFields(coverage, fields, exs.BarFamily()); err != nil {
		return nil, err
	}
	if coverage == nil {
		return q.querySeriesFieldsRaw(exs, timeframe, fields, startMs, endMs, limit, withUnFinish)
	}
	read := func(readStartMS, readEndMS int64, readLimit int, readWithUnFinish,
		reverse bool,
	) ([]*AdjInfo, []*DataSeries, *errs.Error) {
		rows, readErr := q.querySeriesFieldsRawMode(exs, timeframe, fields, readStartMS, readEndMS,
			readLimit, readWithUnFinish, reverse)
		return nil, rows, readErr
	}
	var rows []*DataSeries
	var err *errs.Error
	if q.usesExplicitExchange() {
		_, rows, err = readHistoricalCoverageSeriesWithOptions(coverage, exs, timeframe, startMs, endMs, limit, withUnFinish,
			read, coverageQueryOptionsFromKline(options), q.exchange)
	} else {
		_, rows, err = readHistoricalCoverageSeriesWithOptions(coverage, exs, timeframe, startMs, endMs, limit, withUnFinish,
			read, coverageQueryOptionsFromKline(options))
	}
	return rows, err
}

func (q *Queries) querySeriesFieldsRaw(exs *Instrument, timeframe string, fields []string, startMs, endMs int64, limit int, withUnFinish bool) ([]*DataSeries, *errs.Error) {
	return q.querySeriesFieldsRawMode(exs, timeframe, fields, startMs, endMs, limit, withUnFinish,
		startMs == 0 && limit > 0)
}

// querySeriesFieldsRawMode reads the raw (pre-coverage-adjustment) series. An
// aggregated timeframe is resampled from its stored sub-timeframe, which needs
// the full OHLCV columns even when the caller projects only some of them.
func (q *Queries) querySeriesFieldsRawMode(exs *Instrument, timeframe string, fields []string,
	startMs, endMs int64, limit int, withUnFinish, revRead bool,
) ([]*DataSeries, *errs.Error) {
	fam := exs.BarFamily()
	requested := fam.ResolveFields(fields)
	queryFields, widened := aggregationQueryFields(fam, timeframe, fields)
	rows, err := q.querySeriesFieldsRawCore(exs, timeframe, queryFields, startMs, endMs, limit, withUnFinish, revRead)
	if err == nil && widened {
		projectSeriesFields(rows, requested)
	}
	return rows, err
}

func (q *Queries) querySeriesFieldsRawCore(exs *Instrument, timeframe string, fields []string,
	startMs, endMs int64, limit int, withUnFinish, revRead bool,
) ([]*DataSeries, *errs.Error) {
	fields = exs.BarFamily().ResolveFields(fields)
	tfMSecs := int64(utils2.TFToSecs(timeframe) * 1000)
	boundedReverse := revRead && startMs > 0
	options := q.klineRuntimeOptions()
	cal := q.calendarOf(exs)
	startMs, endMs = parseDownArgsCal(cal, tfMSecs, startMs, endMs, limit, withUnFinish, options.nowMS())
	maxEndMs := endMs
	finishEndMS := cal.Align(tfMSecs, endMs)
	unFinishMS := int64(0)
	if withUnFinish {
		curMs := options.nowMS()
		unFinishMS = cal.Align(tfMSecs, curMs)
		if finishEndMS > unFinishMS {
			finishEndMS = unFinishMS
		}
	}
	coverage := historicalCoverageForQueryWithOptions(exs.Symbol, options)
	coverageOptions := coverageQueryOptionsFromKline(options)
	consumerIntervals := historicalCoverageIntervalsWithOptions(coverage, exs.Symbol, timeframe, startMs, finishEndMS, coverageOptions)
	var listingPrefix historicalListingPrefix
	var hasListingPrefix bool
	if q.usesExplicitExchange() {
		listingPrefix, hasListingPrefix = legacyListingPrefixProofWithOptions(
			coverage, exs, timeframe, startMs, consumerIntervals, coverageOptions, q.exchange)
	} else {
		listingPrefix, hasListingPrefix = legacyListingPrefixProofWithOptions(
			coverage, exs, timeframe, startMs, consumerIntervals, coverageOptions)
	}
	physicalStart, physicalStop, physicalBound, coverageErr := historicalPhysicalCoverageBoundsWithListingPrefixWithOptions(
		coverage, exs.Symbol, timeframe, startMs, finishEndMS, hasListingPrefix, coverageOptions)
	if coverageErr != nil {
		return nil, coverageErr
	}
	if physicalBound {
		if physicalStop <= physicalStart {
			return nil, nil
		}
		startMs, finishEndMS = physicalStart, physicalStop
	}
	rows, subTF, err := q.querySeriesRows(exs, timeframe, fields, startMs, finishEndMS, limit,
		revRead, boundedReverse || physicalBound)
	if err != nil {
		return nil, err
	}
	if revRead {
		utils.ReverseArr(rows)
	}
	if hasListingPrefix && listingPrefix.minuteStartMS < listingPrefix.storageStartMS &&
		shouldRestoreHistoricalListingPrefix(timeframe, subTF, listingPrefix, rows) {
		queryStorageTF := subTF
		if queryStorageTF == "" {
			queryStorageTF = timeframe
		}
		if queryStorageTF != listingPrefix.storageTF {
			return nil, errs.NewMsg(core.ErrBadConfig,
				"historical listing prefix storage mismatch for %s %s: query=%s proof=%s",
				exs.Symbol, timeframe, queryStorageTF, listingPrefix.storageTF)
		}
		minuteRows, minuteSubTF, listingErr := q.querySeriesRows(exs, "1m", fields,
			listingPrefix.minuteStartMS, listingPrefix.storageStartMS, 0, false, true)
		if listingErr != nil {
			return nil, listingErr
		}
		if minuteSubTF != "" {
			return nil, errs.NewMsg(core.ErrBadConfig,
				"historical listing prefix for %s resolved 1m through %s", exs.Symbol, minuteSubTF)
		}
		if q.usesExplicitExchange() {
			rows, listingErr = prependHistoricalListingPrefix(exs, listingPrefix, minuteRows, rows, q.exchange)
		} else {
			rows, listingErr = prependHistoricalListingPrefix(exs, listingPrefix, minuteRows, rows)
		}
		if listingErr != nil {
			return nil, listingErr
		}
	}
	if subTF != "" && len(rows) > 0 {
		fromTFMS := int64(utils2.TFToSecs(subTF) * 1000)
		var lastFinish bool
		var err_ error
		rows, lastFinish, err_ = ResampleDataSeries(exs, timeframe, rows, nil, tfMSecs, 0, fromTFMS, cal, false)
		if err_ != nil {
			return nil, errs.New(core.ErrInvalidBars, err_)
		}
		if !lastFinish && len(rows) > 0 {
			rows = rows[:len(rows)-1]
		}
	}
	if len(rows) > limit && limit > 0 {
		if revRead {
			rows = rows[len(rows)-limit:]
		} else {
			rows = rows[:limit]
		}
	}
	if len(rows) == 0 && maxEndMs-endMs > tfMSecs {
		return q.querySeriesFieldsRawMode(exs, timeframe, fields, endMs, maxEndMs, limit,
			withUnFinish, revRead)
	} else if withUnFinish && len(rows) > 0 && cal.NextBar(tfMSecs, rows[len(rows)-1].TimeMS) == unFinishMS {
		unbar, _, _ := getUnFinish(q, exs.ID, timeframe, unFinishMS, cal.BarEnd(tfMSecs, unFinishMS), "query")
		if unbar != nil {
			rows = append(rows, NewDataSeriesFromKline(exs, timeframe, unbar, nil, false, false, cal))
		}
	}
	return rows, nil
}

func shouldRestoreHistoricalListingPrefix(timeframe, subTF string, prefix historicalListingPrefix,
	rows []*DataSeries,
) bool {
	if len(rows) == 0 || rows[0] == nil {
		return false
	}
	if subTF == "" {
		return timeframe == prefix.storageTF && rows[0].TimeMS == prefix.bucketStartMS
	}
	return subTF == prefix.storageTF &&
		(rows[0].TimeMS == prefix.bucketStartMS || rows[0].TimeMS == prefix.storageStartMS)
}

func (q *Queries) QuerySeriesBatch(exsMap map[int32]*Instrument, timeframe string, startMs, endMs int64, limit int, handle func(int32, []*DataSeries)) *errs.Error {
	return q.QuerySeriesBatchFields(exsMap, timeframe, nil, startMs, endMs, limit, handle)
}

func (q *Queries) QuerySeriesBatchFields(exsMap map[int32]*Instrument, timeframe string, fields []string, startMs, endMs int64, limit int, handle func(int32, []*DataSeries)) *errs.Error {
	if len(exsMap) == 0 {
		return nil
	}
	options, optionsErr := q.requireExplicitKlineRuntime()
	if optionsErr != nil {
		return optionsErr
	}
	if options.strictHistoricalReplay() {
		sids := make([]int, 0, len(exsMap))
		for sid := range exsMap {
			sids = append(sids, int(sid))
		}
		sort.Ints(sids)
		for _, value := range sids {
			sid := int32(value)
			exs := exsMap[sid]
			rows, err := q.QuerySeriesFields(exs, timeframe, fields, startMs, endMs, limit, false)
			if err != nil {
				return err
			}
			handle(sid, rows)
		}
		return nil
	}
	return q.querySeriesBatchFieldsRaw(exsMap, timeframe, fields, startMs, endMs, limit, handle)
}

// querySeriesBatchFieldsRaw reads the batch family by family (one query per family table) and hands the
// instruments over in ascending sid order.
func (q *Queries) querySeriesBatchFieldsRaw(exsMap map[int32]*Instrument, timeframe string, fields []string, startMs, endMs int64, limit int, handle func(int32, []*DataSeries)) *errs.Error {
	groups := make(map[*BarFamily]map[int32]*Instrument)
	for sid, exs := range exsMap {
		fam := exs.BarFamily()
		if groups[fam] == nil {
			groups[fam] = make(map[int32]*Instrument)
		}
		groups[fam][sid] = exs
	}
	if len(groups) == 1 {
		for fam := range groups {
			return q.querySeriesBatchFamily(fam, exsMap, timeframe, fields, startMs, endMs, limit, handle)
		}
	}
	collected := make(map[int32][]*DataSeries, len(exsMap))
	for _, fam := range barFamilies {
		group := groups[fam]
		if len(group) == 0 {
			continue
		}
		if err := q.querySeriesBatchFamily(fam, group, timeframe, fields, startMs, endMs, limit, func(sid int32, rows []*DataSeries) {
			collected[sid] = rows
		}); err != nil {
			return err
		}
	}
	sids := make([]int32, 0, len(exsMap))
	for sid := range exsMap {
		sids = append(sids, sid)
	}
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	for _, sid := range sids {
		handle(sid, collected[sid])
	}
	return nil
}

func (q *Queries) querySeriesBatchFamily(fam *BarFamily, exsMap map[int32]*Instrument, timeframe string, fields []string, startMs, endMs int64, limit int, handle func(int32, []*DataSeries)) *errs.Error {
	requested := fam.ResolveFields(fields)
	fields, widened := aggregationQueryFields(fam, timeframe, fields)
	if widened {
		inner := handle
		handle = func(sid int32, rows []*DataSeries) {
			projectSeriesFields(rows, requested)
			inner(sid, rows)
		}
	}
	tfMSecs := int64(utils2.TFToSecs(timeframe) * 1000)
	options := q.klineRuntimeOptions()
	startMs, endMs = parseDownArgsAt(tfMSecs, startMs, endMs, limit, false, options.nowMS())
	// One time window serves every instrument of the batch: it is bounded on the epoch grid, which is never
	// earlier than a session bar's own bound, and each instrument drops its unfinished bar after resampling.
	finishEndMS := calendar.FullDay.Align(tfMSecs, endMs)
	if options.Live {
		curMs := options.nowMS()
		unFinishMS := calendar.FullDay.Align(tfMSecs, curMs)
		if finishEndMS > unFinishMS {
			finishEndMS = unFinishMS
		}
	}
	if !q.isQuestDB() {
		return q.querySeriesBatchPg(fam, exsMap, timeframe, fields, startMs, finishEndMS, tfMSecs, handle)
	}
	sidTA := make([]string, 0, len(exsMap))
	for _, exs := range exsMap {
		sidTA = append(sidTA, fmt.Sprintf("%v", exs.ID))
	}
	sidText := strings.Join(sidTA, ", ")
	sql := fmt.Sprintf(`
select cast(ts as long)/1000,%s from $tbl
where ts >= cast(%v as timestamp) and ts < cast(%v as timestamp) and sid in (%v)
order by sid,ts`, klineSelectProjection(fields, true), startMs*1000, finishEndMS*1000, sidText)
	subTF, pgRows, err_ := queryHyper(q, fam, timeframe, sql, 0)
	return handleSeriesBatchFieldsWithQuery(q, fam, exsMap, timeframe, fields, tfMSecs, subTF, pgRows, err_, handle)
}

func (q *Queries) InsertSeries(timeFrame string, exs *Instrument, rows []*DataSeries, aggBig bool) (int64, *errs.Error) {
	return q.InsertOHLCVSeriesAuto(timeFrame, exs, rows, aggBig)
}

func (q *Queries) UpdateSeries(exs *Instrument, timeFrame string, startMS, endMS int64, rows []*DataSeries, aggBig bool, skipHoles ...bool) *errs.Error {
	if _, err := q.requireKlineRuntimeOptions(); err != nil {
		return err
	}
	if _, err := normalizeOHLCVSeries(rows, exs.ID); err != nil {
		return err
	}
	return q.UpdateKRange(exs, timeFrame, startMS, endMS, aggBig, skipHoles...)
}

func AutoFetchSeries(exchange banexg.BanExchange, exs *Instrument, timeFrame string, startMS, endMS int64,
	limit int, withUnFinish bool, pBar *utils.PrgBar) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	sess, conn, err := Conn(nil)
	if err != nil {
		if pBar != nil {
			pBar.Add(core.StepTotal)
		}
		return nil, nil, err
	}
	defer conn.Release()
	return autoFetchSeriesWithOptions(timeFrame, startMS, endMS, limit, withUnFinish, pBar,
		func(downTF string, downStartMS, downEndMS int64) *errs.Error {
			_, downErr := sess.DownOHLCV2DBForRequestedTF(exchange, exs, downTF, timeFrame,
				downStartMS, downEndMS, pBar)
			return downErr
		}, func(readStartMS, readEndMS int64, readLimit int, readWithUnFinish bool) ([]*AdjInfo, []*DataSeries, *errs.Error) {
			return sess.GetSeries(exs, timeFrame, readStartMS, readEndMS, readLimit, readWithUnFinish)
		}, LegacyKlineRuntimeOptions(), exs)
}

// AutoFetchSeries runs the same read/download policy on an explicit query
// owner. Callers must keep q valid for the duration of the operation.
func (q *Queries) AutoFetchSeries(exchange banexg.BanExchange, exs *Instrument, timeFrame string,
	startMS, endMS int64, limit int, withUnFinish bool, pBar *utils.PrgBar,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	options, optionsErr := q.requireExplicitKlineRuntime()
	if optionsErr != nil {
		return nil, nil, optionsErr
	}
	return q.AutoFetchSeriesWithOptions(exchange, exs, timeFrame, startMS, endMS, limit, withUnFinish, pBar,
		options)
}

// AutoFetchSeriesWithOptions is the explicit-runtime counterpart to
// AutoFetchSeries. Download gating and implicit range alignment use options;
// reads remain on this query owner and therefore retain the DataSeries.Values
// contract.
func (q *Queries) AutoFetchSeriesWithOptions(exchange banexg.BanExchange, exs *Instrument, timeFrame string,
	startMS, endMS int64, limit int, withUnFinish bool, pBar *utils.PrgBar, options KlineRuntimeOptions,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	if q == nil || q.db == nil {
		return nil, nil, errs.NewMsg(core.ErrDbConnFail, "database query is not configured")
	}
	query := q.WithKlineRuntimeOptions(options)
	if exchange != nil {
		query = query.WithExchange(exchange)
	}
	if _, optionsErr := query.requireExplicitKlineRuntime(); optionsErr != nil {
		return nil, nil, optionsErr
	}
	return autoFetchSeriesWithOptions(timeFrame, startMS, endMS, limit, withUnFinish, pBar,
		func(downTF string, downStartMS, downEndMS int64) *errs.Error {
			_, downErr := query.DownOHLCV2DBForRequestedTFWithOptions(exchange, exs, downTF, timeFrame,
				downStartMS, downEndMS, pBar, options)
			return downErr
		}, func(readStartMS, readEndMS int64, readLimit int, readWithUnFinish bool) ([]*AdjInfo, []*DataSeries, *errs.Error) {
			return query.GetSeries(exs, timeFrame, readStartMS, readEndMS, readLimit, readWithUnFinish)
		}, options, exs)
}

func autoFetchSeries(timeFrame string, startMS, endMS int64, limit int, withUnFinish bool, pBar *utils.PrgBar,
	download func(string, int64, int64) *errs.Error, read seriesFieldsReader,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	return autoFetchSeriesWithOptions(timeFrame, startMS, endMS, limit, withUnFinish, pBar, download, read,
		LegacyKlineRuntimeOptions())
}

func autoFetchSeriesWithOptions(timeFrame string, startMS, endMS int64, limit int, withUnFinish bool, pBar *utils.PrgBar,
	download func(string, int64, int64) *errs.Error, read seriesFieldsReader, options KlineRuntimeOptions,
	instrument ...*Instrument,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	// The instrument, when given, decides the download timeframe and the bar grid of the requested range.
	var exs *Instrument
	if len(instrument) > 0 {
		exs = instrument[0]
	}
	if options.allowDownload() {
		downTF, err := GetDownTFFor(exs, timeFrame)
		if err != nil {
			if pBar != nil {
				pBar.Add(core.StepTotal)
			}
			return nil, nil, err
		}
		tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
		downStartMS, downEndMS := parseDownArgsCal(exs.Calendar(), tfMSecs, startMS, endMS, limit, withUnFinish, options.nowMS())
		if err = download(downTF, downStartMS, downEndMS); err != nil {
			return nil, nil, err
		}
		return read(downStartMS, downEndMS, limit, withUnFinish)
	} else if pBar != nil {
		pBar.Add(core.StepTotal)
	}
	return read(startMS, endMS, limit, withUnFinish)
}

func GetSeries(exs *Instrument, timeFrame string, startMS, endMS int64, limit int, withUnFinish bool) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	retry, maxRetry := 0, 3
	for retry < maxRetry {
		sess, conn, err := Conn(nil)
		if err != nil {
			return nil, nil, err
		}
		adjs, rows, err := sess.GetSeries(exs, timeFrame, startMS, endMS, limit, withUnFinish)
		conn.Release()
		if err != nil && err.Code == core.ErrDbConnFail && retry < maxRetry+1 {
			retry += 1
			core.Sleep(time.Millisecond * 1000 * time.Duration(retry))
			continue
		}
		return adjs, rows, err
	}
	return nil, nil, errs.NewMsg(core.ErrDbReadFail, "max retry exceed")
}

func (q *Queries) GetSeries(exs *Instrument, timeFrame string, startMS, endMS int64, limit int, withUnFinish bool) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	return q.GetSeriesFields(exs, timeFrame, nil, startMS, endMS, limit, withUnFinish)
}

// GetPhysicalSeriesFields is used by the feeder's internal canonical physical
// timeframe loader. It accepts only the immutable PhysicalBars proof for the
// requested storage timeframe; ordinary strategy reads remain Bars-gated.
func (q *Queries) GetPhysicalSeriesFields(exs *Instrument, timeFrame string, fields []string,
	startMS, endMS int64, limit int, withUnFinish bool,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	return q.GetPhysicalSeriesFieldsForConsumer(exs, timeFrame, fields, timeFrame,
		startMS, endMS, limit, withUnFinish)
}

// GetPhysicalSeriesFieldsForConsumer permits an internal physical loader to
// use the extension tail only when its logical consumer is covered too.
func (q *Queries) GetPhysicalSeriesFieldsForConsumer(exs *Instrument, timeFrame string, fields []string,
	consumerTimeframe string, startMS, endMS int64, limit int, withUnFinish bool,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	options, optionsErr := q.requireExplicitKlineRuntime()
	if optionsErr != nil {
		return nil, nil, optionsErr
	}
	coverage := historicalCoverageForQueryWithOptions(exs.Symbol, options)
	if coverage == nil {
		return q.getSeriesFieldsRaw(exs, timeFrame, fields, startMS, endMS, limit, withUnFinish)
	}
	storageTF, err := PhysicalKlineStorageTimeframe(timeFrame)
	if err != nil {
		return nil, nil, err
	}
	if storageTF != timeFrame {
		return nil, nil, errs.NewMsg(core.ErrBadConfig,
			"physical series read requires canonical storage timeframe: %s via %s", timeFrame, storageTF)
	}
	if err = validateHistoricalCoverageFields(coverage, fields, exs.BarFamily()); err != nil {
		return nil, nil, err
	}
	coverageOptions := coverageQueryOptionsFromKline(options)
	intervals := historicalPhysicalCoverageIntervalsWithOptions(coverage, exs.Symbol, timeFrame, consumerTimeframe, startMS, endMS, coverageOptions)
	// A derived consumer may legitimately begin with a partially listed bucket.
	// Keep the physical loader aligned with the ordinary read path by restoring
	// the separately proved listing prefix, but never apply it to a direct
	// physical-timeframe read.
	if consumerTimeframe != "" && consumerTimeframe != timeFrame {
		if q.usesExplicitExchange() {
			intervals = extendLegacyListingCoverageWithOptions(coverage, exs, consumerTimeframe, startMS, intervals, coverageOptions, q.exchange)
		} else {
			intervals = extendLegacyListingCoverageWithOptions(coverage, exs, consumerTimeframe, startMS, intervals, coverageOptions)
		}
	}
	return readHistoricalCoverageIntervals(coverage, exs, timeFrame, startMS, endMS, limit, withUnFinish,
		intervals, func(readStartMS, readEndMS int64, readLimit int, readWithUnFinish, reverse bool) (
			[]*AdjInfo, []*DataSeries, *errs.Error,
		) {
			return q.getSeriesFieldsRawMode(exs, timeFrame, fields, readStartMS, readEndMS,
				readLimit, readWithUnFinish, reverse)
		})
}

func (q *Queries) GetSeriesFields(exs *Instrument, timeFrame string, fields []string, startMS, endMS int64, limit int, withUnFinish bool) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	options, optionsErr := q.requireExplicitKlineRuntime()
	if optionsErr != nil {
		return nil, nil, optionsErr
	}
	coverage := historicalCoverageForQueryWithOptions(exs.Symbol, options)
	if err := validateHistoricalCoverageFields(coverage, fields, exs.BarFamily()); err != nil {
		return nil, nil, err
	}
	if coverage == nil {
		return q.getSeriesFieldsRaw(exs, timeFrame, fields, startMS, endMS, limit, withUnFinish)
	}
	read := func(startMS, endMS int64, limit int, withUnFinish, reverse bool) ([]*AdjInfo, []*DataSeries, *errs.Error) {
		return q.getSeriesFieldsRawMode(exs, timeFrame, fields, startMS, endMS, limit, withUnFinish, reverse)
	}
	if q.usesExplicitExchange() {
		return readHistoricalCoverageSeriesWithOptions(coverage, exs, timeFrame, startMS, endMS, limit, withUnFinish,
			read, coverageQueryOptionsFromKline(options), q.exchange)
	}
	return readHistoricalCoverageSeriesWithOptions(coverage, exs, timeFrame, startMS, endMS, limit, withUnFinish,
		read, coverageQueryOptionsFromKline(options))
}

func (q *Queries) getSeriesFieldsRaw(exs *Instrument, timeFrame string, fields []string, startMS, endMS int64, limit int, withUnFinish bool) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	return q.getSeriesFieldsRawMode(exs, timeFrame, fields, startMS, endMS, limit, withUnFinish,
		startMS == 0 && limit > 0)
}

// getSeriesFieldsRawMode reads raw rows and the adjustment segments of the instrument (GetAdjs). Rows are never
// adjusted here: callers apply the mode they need (FactorLine.Adjust, ApplyAdj).
//
// A continuous series (Instrument.Combined, or a line that names contracts) has no rows of its own: it is read
// segment by segment from the contract of each segment, and every row carries its segment in Adj. Any other
// instrument is read from its own table, with the segments of its line when it has factors. A query without a
// catalog consults the factors of continuous series only, because it has no cache to make the lookup free.
func (q *Queries) getSeriesFieldsRawMode(exs *Instrument, timeFrame string, fields []string,
	startMS, endMS int64, limit int, withUnFinish, reverse bool,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	var line *FactorLine
	// Combined is populated from banexg.Market.Combined at the symbol boundary.
	if exs.Combined || (q != nil && q.symbols != nil) {
		var err *errs.Error
		if line, err = q.GetFactorLine(context.Background(), exs.ID); err != nil {
			return nil, nil, err
		}
	}
	if line.Empty() && !exs.Combined {
		rows, err := q.querySeriesFieldsRawMode(exs, timeFrame, fields, startMS, endMS, limit,
			withUnFinish, reverse)
		return nil, rows, err
	}
	nowMS := q.klineRuntimeOptions().nowMS()
	adjs := openEndedSegments(line.Segments(core.AdjFront, nowMS, nowMS))
	if !exs.Combined && !line.Continuous() {
		rows, err := q.querySeriesFieldsRawMode(exs, timeFrame, fields, startMS, endMS, limit,
			withUnFinish, reverse)
		return adjs, rows, err
	}
	if !line.Empty() {
		stopMS := endMS
		if stopMS == 0 {
			stopMS = nowMS
		}
		for i, p := range line.Points {
			last := i+1 == len(line.Points)
			if p.SubID != 0 && p.Ins == nil && p.StartMS < stopMS && (last || line.Points[i+1].StartMS > startMS) {
				return nil, nil, errs.NewMsg(core.ErrInvalidSymbol,
					"continuous series %s: contract sid %d trading from %d is not in the instrument catalog",
					exs.Symbol, p.SubID, p.StartMS)
			}
		}
	}
	if exs.Combined && !line.Empty() {
		// A segment of a continuous series that names no contract (sub_id = 0) holds the series' own bars.
		for i, p := range line.Points {
			if p.SubID == 0 && adjs[i].Instrument == nil {
				adjs[i].Instrument = exs
			}
		}
	}
	rows, err := q.getAdjSeriesFieldsMode(adjs, timeFrame, fields, startMS, endMS, limit,
		withUnFinish, reverse, q.querySeriesFieldsRawMode)
	if err != nil {
		return nil, nil, err
	}
	return adjs, bindSeriesTarget(rows, exs), nil
}

// openEndedSegments lets the last segment of a read run on. Segments ends the line at the runtime clock, but the
// clock only bounds what exists in a live run: a back-test reads ahead of its simulated clock (a page of bars
// up to the end of the range), so a clock-bounded last segment would hide the bars of the contract a roll point
// switches to until the clock has passed the point, which the bars of that contract themselves have to advance.
// The caller's end bound (getAdjSeriesFieldsMode) still limits every read.
func openEndedSegments(adjs []*AdjInfo) []*AdjInfo {
	if n := len(adjs); n > 0 {
		adjs[n-1].StopMS = math.MaxInt64
	}
	return adjs
}

func bindSeriesTarget(rows []*DataSeries, exs *Instrument) []*DataSeries {
	if len(rows) == 0 || exs == nil {
		return rows
	}
	out := make([]*DataSeries, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		cp := *row
		cp.Sid = exs.ID
		cp.Ins = exs
		out = append(out, &cp)
	}
	return out
}

func (q *Queries) GetAdjSeries(adjs []*AdjInfo, timeFrame string, startMS, endMS int64, limit int, withUnFinish bool) ([]*DataSeries, *errs.Error) {
	return q.GetAdjSeriesFields(adjs, timeFrame, nil, startMS, endMS, limit, withUnFinish)
}

func (q *Queries) GetAdjSeriesFields(adjs []*AdjInfo, timeFrame string, fields []string, startMS, endMS int64, limit int, withUnFinish bool) ([]*DataSeries, *errs.Error) {
	if _, err := q.requireExplicitKlineRuntime(); err != nil {
		return nil, err
	}
	return q.getAdjSeriesFields(adjs, timeFrame, fields, startMS, endMS, limit, withUnFinish,
		q.QuerySeriesFields)
}

type querySeriesFieldsFunc func(*Instrument, string, []string, int64, int64, int, bool) ([]*DataSeries, *errs.Error)

type querySeriesFieldsModeFunc func(*Instrument, string, []string, int64, int64, int, bool,
	bool,
) ([]*DataSeries, *errs.Error)

func (q *Queries) getAdjSeriesFields(adjs []*AdjInfo, timeFrame string, fields []string, startMS, endMS int64,
	limit int, withUnFinish bool, read querySeriesFieldsFunc,
) ([]*DataSeries, *errs.Error) {
	return q.getAdjSeriesFieldsMode(adjs, timeFrame, fields, startMS, endMS, limit, withUnFinish,
		startMS == 0 && limit > 0,
		func(exs *Instrument, timeframe string, fields []string, startMS, endMS int64, limit int,
			withUnFinish, reverse bool,
		) ([]*DataSeries, *errs.Error) {
			if reverse {
				startMS = 0
			}
			return read(exs, timeframe, fields, startMS, endMS, limit, withUnFinish)
		})
}

func (q *Queries) getAdjSeriesFieldsMode(adjs []*AdjInfo, timeFrame string, fields []string,
	startMS, endMS int64, limit int, withUnFinish, revRead bool, read querySeriesFieldsModeFunc,
) ([]*DataSeries, *errs.Error) {
	if len(adjs) == 0 {
		return nil, nil
	}
	if endMS == 0 {
		endMS = q.klineRuntimeOptions().nowMS()
	}
	var result []*DataSeries
	if revRead {
		utils.ReverseArr(adjs)
		defer utils.ReverseArr(adjs)
	}
	for _, f := range adjs {
		// A segment without a contract (a point of an ordinary instrument) has no rows of another series.
		if f.Instrument == nil || f.StartMS >= endMS || f.StopMS <= startMS {
			continue
		}
		start := max(f.StartMS, startMS)
		stop := min(f.StopMS, endMS)
		rows, err := read(f.Instrument, timeFrame, fields, start, stop, limit, withUnFinish, revRead)
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			row.Adj = f
		}
		if revRead {
			result = append(rows, result...)
		} else {
			result = append(result, rows...)
		}
		withUnFinish = false
		if limit > 0 && len(result) >= limit {
			if len(result) > limit {
				if revRead {
					result = result[len(result)-limit:]
				} else {
					result = result[:limit]
				}
			}
			break
		}
	}
	return result, nil
}

func (q *Queries) querySeriesRows(exs *Instrument, timeframe string, fields []string, startMs, finishEndMS int64,
	limit int, revRead, boundedReverse bool,
) ([]*DataSeries, string, *errs.Error) {
	if !q.isQuestDB() {
		rows, subTF, err := q.querySeriesPg(exs, timeframe, fields, startMs, finishEndMS, limit,
			revRead, boundedReverse)
		if err != nil {
			return nil, "", NewDbErr(core.ErrDbReadFail, err)
		}
		return rows, subTF, nil
	}
	fam := exs.BarFamily()
	projection := klineSelectProjection(fields, false)
	var sql string
	if revRead {
		lowerBound := ""
		if boundedReverse {
			lowerBound = fmt.Sprintf(" and ts >= cast(%v as timestamp)", startMs*1000)
		}
		sql = fmt.Sprintf(`
select cast(ts as long)/1000,%s from $tbl
where sid=%d%s and ts < cast(%v as timestamp)
order by ts desc`, projection, exs.ID, lowerBound, finishEndMS*1000)
	} else {
		if limit == 0 {
			// Upper bound of the rows in the window; a session calendar has fewer.
			tfMSecs := int64(utils2.TFToSecs(timeframe) * 1000)
			limit = int((finishEndMS-startMs)/tfMSecs) + 1
		}
		sql = fmt.Sprintf(`
select cast(ts as long)/1000,%s from $tbl
where sid=%d and ts >= cast(%v as timestamp) and ts < cast(%v as timestamp)
order by ts`, projection, exs.ID, startMs*1000, finishEndMS*1000)
	}
	subTF, pgRows, err_ := queryHyper(q, fam, timeframe, sql, limit)
	rows, err_ := mapToSeriesFieldsWithContext(q.seriesReadContext(), exs, timeframe, fields, pgRows, err_)
	if err_ != nil {
		return nil, "", NewDbErr(core.ErrDbReadFail, err_)
	}
	return rows, subTF, nil
}

func (q *Queries) querySeriesPg(exs *Instrument, timeframe string, fields []string, startMs, endMs int64,
	limit int, revRead, boundedReverse bool,
) ([]*DataSeries, string, error) {
	tblName, subTF, rate := resolveBarTable(exs.BarFamily(), timeframe)
	if limit > 0 && subTF != "" && rate > 1 {
		limit = rate * (limit + 1)
	}
	projection := klineSelectProjection(fields, false)
	var sql string
	if revRead {
		timeFilter := fmt.Sprintf("time < %d", endMs)
		if boundedReverse {
			timeFilter = buildPgTimeFilter(startMs, endMs)
		}
		sql = fmt.Sprintf(`SELECT time,%s FROM %s
	WHERE sid=%d AND %s
	ORDER BY time DESC`, projection, tblName, exs.ID, timeFilter)
	} else {
		sql = fmt.Sprintf(`SELECT time,%s FROM %s
	WHERE sid=%d AND %s
	ORDER BY time`, projection, tblName, exs.ID, buildPgTimeFilter(startMs, endMs))
	}
	if limit > 0 {
		sql += fmt.Sprintf(" LIMIT %d", limit)
	}
	pgRows, err := q.db.Query(context.Background(), sql)
	rows, err := mapToSeriesFieldsWithContext(q.seriesReadContext(), exs, timeframe, fields, pgRows, err)
	return rows, subTF, err
}

func quoteSeriesFields(fields []string) []string {
	out := make([]string, 0, len(fields))
	for _, field := range fields {
		out = append(out, quoteIdent(field))
	}
	return out
}

// klineSelectProjection is the select list of a bar read for an already resolved field list (see
// BarFamily.ResolveFields).
func klineSelectProjection(fields []string, includeSID bool) string {
	cols := quoteSeriesFields(fields)
	if includeSID {
		cols = append(cols, quoteIdent("sid"))
	}
	return strings.Join(cols, ",")
}

func (q *Queries) querySeriesBatchPg(fam *BarFamily, exsMap map[int32]*Instrument, timeframe string, fields []string, startMs, finishEndMS, tfMSecs int64, handle func(int32, []*DataSeries)) *errs.Error {
	sidTA := make([]string, 0, len(exsMap))
	for _, exs := range exsMap {
		sidTA = append(sidTA, itoa(int64(exs.ID)))
	}
	tblName, subTF, _ := resolveBarTable(fam, timeframe)
	sidText := strings.Join(sidTA, ",")
	sql := fmt.Sprintf(`SELECT time,%s FROM %s
WHERE %s AND sid IN (%s)
ORDER BY sid, time`, klineSelectProjection(fields, true), tblName, buildPgTimeFilter(startMs, finishEndMS), sidText)
	pgRows, err_ := q.db.Query(context.Background(), sql)
	return handleSeriesBatchFieldsWithQuery(q, fam, exsMap, timeframe, fields, tfMSecs, subTF, pgRows, err_, handle)
}

func handleSeriesBatch(exsMap map[int32]*Instrument, timeframe string, tfMSecs int64, subTF string, pgRows pgx.Rows, err_ error, handle func(int32, []*DataSeries)) *errs.Error {
	return handleSeriesBatchFields(exsMap, timeframe, DefaultKlineFields(), tfMSecs, subTF, pgRows, err_, handle)
}

func handleSeriesBatchFields(exsMap map[int32]*Instrument, timeframe string, fields []string, tfMSecs int64, subTF string, pgRows pgx.Rows, err_ error, handle func(int32, []*DataSeries)) *errs.Error {
	return handleSeriesBatchFieldsWithQuery(nil, BarFamilyFor("", ""), exsMap, timeframe, fields, tfMSecs, subTF, pgRows, err_, handle)
}

func handleSeriesBatchFieldsWithQuery(q *Queries, fam *BarFamily, exsMap map[int32]*Instrument, timeframe string, fields []string, tfMSecs int64, subTF string, pgRows pgx.Rows, err_ error, handle func(int32, []*DataSeries)) *errs.Error {
	if err_ != nil {
		return NewDbErr(core.ErrDbReadFail, err_)
	}
	defer pgRows.Close()
	if len(fields) == 0 {
		fields = fam.names
	}
	// The rows read are bars of the stored sub-timeframe when the requested one is resampled.
	fromTFMS, readTFMS := int64(0), tfMSecs
	if subTF != "" {
		fromTFMS = int64(utils2.TFToSecs(subTF) * 1000)
		readTFMS = fromTFMS
	}
	grouped := make(map[int32][]*DataSeries, len(exsMap))
	var timeMS int64
	var sid int32
	values := make([]any, len(fields))
	targets := make([]any, 2+len(fields))
	targets[0] = &timeMS
	for i := range values {
		targets[i+1] = &values[i]
	}
	targets[len(targets)-1] = &sid
	for pgRows.Next() {
		timeMS = 0
		sid = 0
		clear(values)
		if err := pgRows.Scan(targets...); err != nil {
			return NewDbErr(core.ErrDbReadFail, err)
		}
		valueMap := make(map[string]any, len(fields))
		for i, field := range fields {
			valueMap[field] = values[i]
		}
		ins := exsMap[sid]
		grouped[sid] = append(grouped[sid], &DataSeries{
			Source: SeriesSourceKline, Sid: sid, TimeMS: timeMS, EndMS: q.calendarOf(ins).BarEnd(readTFMS, timeMS),
			TimeFrame: timeframe, Closed: true, Values: valueMap, Ins: ins,
		})
	}
	if err := pgRows.Err(); err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	var seriesArr []*DataSeries
	sids := make([]int32, 0, len(exsMap))
	for sid := range exsMap {
		sids = append(sids, sid)
	}
	sort.Slice(sids, func(i, j int) bool { return sids[i] < sids[j] })
	for _, sid := range sids {
		exs := exsMap[sid]
		seriesArr = grouped[sid]
		if fromTFMS > 0 {
			var lastDone bool
			var err error
			seriesArr, lastDone, err = ResampleDataSeries(exs, timeframe, seriesArr, nil, tfMSecs, 0, fromTFMS, q.calendarOf(exs), false)
			if err != nil {
				return errs.New(core.ErrInvalidBars, err)
			}
			if !lastDone && len(seriesArr) > 0 {
				seriesArr = seriesArr[:len(seriesArr)-1]
			}
		}
		handle(sid, seriesArr)
	}
	return nil
}

func mapToSeries(exs *Instrument, timeframe string, pgRows pgx.Rows, err_ error) ([]*DataSeries, error) {
	return mapToSeriesFields(exs, timeframe, DefaultKlineFields(), pgRows, err_)
}

func mapToSeriesFields(exs *Instrument, timeframe string, fields []string, pgRows pgx.Rows, err_ error) ([]*DataSeries, error) {
	return mapToSeriesFieldsWithContext(context.Background(), exs, timeframe, fields, pgRows, err_)
}

func mapToSeriesFieldsWithContext(ctx context.Context, exs *Instrument, timeframe string, fields []string, pgRows pgx.Rows, err_ error) ([]*DataSeries, error) {
	if err_ != nil {
		return nil, err_
	}
	if pgRows == nil {
		return nil, nil
	}
	defer pgRows.Close()
	tfMSecs := int64(utils2.TFToSecs(timeframe) * 1000)
	cal := exs.Calendar()
	full := cal.Full()
	// fields is the projection the query selected, in order; an empty list is every family column.
	if len(fields) == 0 {
		fields = exs.BarFamily().names
	}
	var out []*DataSeries
	byteCounter := SeriesByteCounter{Limit: SeriesReadByteLimit(ctx)}
	var timeMS int64
	values := make([]any, len(fields))
	targets := make([]any, 1+len(fields))
	targets[0] = &timeMS
	for i := range values {
		targets[i+1] = &values[i]
	}
	dec := newRawDecoder(pgRows, len(fields))
	var rowBlock []DataSeries
	for pgRows.Next() {
		timeMS = 0
		clear(values)
		decoded := false
		if dec != nil {
			timeMS, decoded = dec.decode(pgRows, values)
		}
		if !decoded {
			if err := pgRows.Scan(targets...); err != nil {
				return nil, err
			}
		}
		valueMap := make(map[string]any, len(fields))
		for i, field := range fields {
			valueMap[field] = values[i]
		}
		sid := int32(0)
		if exs != nil {
			sid = exs.ID
		}
		if len(rowBlock) == 0 {
			rowBlock = make([]DataSeries, 256)
		}
		row := &rowBlock[0]
		rowBlock = rowBlock[1:]
		endMS := timeMS + tfMSecs
		if !full {
			endMS = cal.BarEnd(tfMSecs, timeMS)
		}
		*row = DataSeries{
			Source: SeriesSourceKline, Sid: sid, TimeMS: timeMS, EndMS: endMS,
			TimeFrame: timeframe, Closed: true, Values: valueMap, Ins: exs,
		}
		if err := byteCounter.AddSeries(row); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, pgRows.Err()
}

func (q *Queries) InsertOHLCVSeriesAuto(timeFrame string, exs *Instrument, rows []*DataSeries, aggBig bool) (int64, *errs.Error) {
	if len(rows) == 0 {
		return 0, nil
	}
	if _, err := q.requireKlineRuntimeOptions(); err != nil {
		return 0, err
	}
	values, err := normalizeOHLCVSeries(rows, exs.ID)
	if err != nil || len(values) == 0 {
		return 0, err
	}
	tblName := exs.BarTable(timeFrame)
	unlock, lockErr := q.tableReadLock(context.Background(), tblName)
	if lockErr != nil {
		return 0, NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	startMS := values[0].TimeMS
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	lastMS := values[len(values)-1].TimeMS
	// The written range ends at the label of the next bar, so that consecutive writes of a session market
	// (across a break, a night or a weekend) record one contiguous range.
	endMS := q.calendarOf(exs).NextBar(tfMSecs, lastMS)
	insTs, addErr := q.AddInsKline(context.Background(), AddInsKlineParams{
		Sid:       exs.ID,
		Timeframe: timeFrame,
		StartMs:   startMS,
		StopMs:    endMS,
	})
	if addErr != nil {
		return 0, NewDbErr(core.ErrDbExecFail, addErr)
	}
	if insTs.IsZero() {
		return 0, nil
	}
	write := q
	var tx pgx.Tx
	if !q.isQuestDB() {
		var txErr error
		tx, write, txErr = q.begin(context.Background())
		if txErr != nil {
			return 0, NewDbErr(core.ErrDbExecFail, txErr)
		}
		defer func() { _ = tx.Rollback(context.Background()) }()
	}
	num, err := write.insertOHLCVRowsLocked(exs.BarFamily(), timeFrame, values)
	if err != nil {
		return num, err
	}
	if err = write.finalizeKlineInsert(exs, timeFrame, startMS, endMS, lastMS, insTs, aggBig); err != nil {
		return num, err
	}
	if tx != nil {
		if err_ := tx.Commit(context.Background()); err_ != nil {
			return num, NewDbErr(core.ErrDbExecFail, err_)
		}
	}
	return num, nil
}

func (q *Queries) InsertOHLCVSeries(timeFrame string, sid int32, rows []*DataSeries) (int64, *errs.Error) {
	return q.InsertOHLCVSeriesContext(context.Background(), timeFrame, sid, rows)
}

// InsertOHLCVSeriesContext carries cancellation through the table lock and
// storage write. The caller retains ownership of any existing transaction.
func (q *Queries) InsertOHLCVSeriesContext(ctx context.Context, timeFrame string, sid int32, rows []*DataSeries) (int64, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	if _, err := q.requireKlineRuntimeOptions(); err != nil {
		return 0, err
	}
	values, err := normalizeOHLCVSeries(rows, sid)
	if err != nil || len(values) == 0 {
		return 0, err
	}
	fam := q.barFamilyOf(sid)
	tblName := fam.Table(timeFrame)
	unlock, lockErr := q.tableReadLock(ctx, tblName)
	if lockErr != nil {
		return 0, NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return q.insertOHLCVRowsLockedContext(ctx, fam, timeFrame, values)
}

// insertOHLCVRows writes rows of one instrument family into its table of timeFrame.
func (q *Queries) insertOHLCVRows(fam *BarFamily, timeFrame string, rows []*DataSeries) (int64, *errs.Error) {
	if !q.isQuestDB() {
		return q.insertOHLCVRowsLocked(fam, timeFrame, rows)
	}
	unlock, lockErr := q.tableReadLock(context.Background(), fam.Table(timeFrame))
	if lockErr != nil {
		return 0, NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return q.insertOHLCVRowsLocked(fam, timeFrame, rows)
}

// insertOHLCVRowsLocked writes rows while the caller holds the target table read lock.
func (q *Queries) insertOHLCVRowsLocked(fam *BarFamily, timeFrame string, rows []*DataSeries) (int64, *errs.Error) {
	return q.insertOHLCVRowsLockedContext(context.Background(), fam, timeFrame, rows)
}

func (q *Queries) insertOHLCVRowsLockedContext(ctx context.Context, fam *BarFamily, timeFrame string, rows []*DataSeries) (int64, *errs.Error) {
	if !q.isQuestDB() {
		return q.insertOHLCVSeriesPgContext(ctx, fam, timeFrame, rows)
	}
	tblName := fam.Table(timeFrame)
	fields := klineExtraFields(fam, rows)
	cols := fam.insertColumns("ts", fields)
	colsPerRow := len(cols)
	const batchRows = 500
	var total int64
	for i := 0; i < len(rows); i += batchRows {
		j := min(len(rows), i+batchRows)
		var b strings.Builder
		b.WriteString("insert into ")
		b.WriteString(quoteIdent(tblName))
		b.WriteString(" (")
		b.WriteString(strings.Join(quoteSeriesFields(cols), ", "))
		b.WriteString(") values ")
		args := make([]any, 0, (j-i)*colsPerRow)
		for k := i; k < j; k++ {
			if k > i {
				b.WriteByte(',')
			}
			p := (k-i)*colsPerRow + 1
			b.WriteByte('(')
			for col := 0; col < colsPerRow; col++ {
				if col > 0 {
					b.WriteByte(',')
				}
				b.WriteString(fmt.Sprintf("$%d", p+col))
			}
			b.WriteByte(')')
			vals := rows[k]
			args = append(args, vals.Sid, time.UnixMilli(vals.TimeMS).UTC())
			for _, field := range cols[2:] {
				args = append(args, fam.writeValue(vals.Values, field))
			}
		}
		_, err := q.db.Exec(ctx, b.String(), args...)
		if err != nil {
			return total, NewDbErr(core.ErrDbExecFail, err)
		}
		total += int64(j - i)
	}
	return total, nil
}

// SubQueries exposes the pgx.Tx method set even when its underlying handle
// is a pool connection. Inspect that handle before deciding SAVEPOINT is valid.
func isOHLCVTransaction(db DBTX) bool {
	for {
		if sub, ok := db.(*SubQueries); ok {
			db = sub.db
			continue
		}
		break
	}
	switch db.(type) {
	case *pgx.Conn, *pgxpool.Conn, *pgxpool.Pool:
		return false
	default:
		_, ok := db.(pgx.Tx)
		return ok
	}
}

func (q *Queries) insertOHLCVSeriesPg(fam *BarFamily, timeFrame string, rows []*DataSeries) (int64, *errs.Error) {
	return q.insertOHLCVSeriesPgContext(context.Background(), fam, timeFrame, rows)
}

// Cleanup must survive caller cancellation without waiting indefinitely.
func rollbackOHLCVTransaction(ctx context.Context, tx pgx.Tx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(cleanup)
}

func (q *Queries) insertOHLCVSeriesPgContext(ctx context.Context, fam *BarFamily, timeFrame string, rows []*DataSeries) (int64, *errs.Error) {
	if !isOHLCVTransaction(q.db) {
		beginner, ok := q.db.(dbBeginner)
		if !ok {
			return 0, NewDbErr(core.ErrDbExecFail, fmt.Errorf("database connection does not support transactions"))
		}
		tx, beginErr := beginner.Begin(ctx)
		if beginErr != nil {
			return 0, NewDbErr(core.ErrDbExecFail, beginErr)
		}
		committed := false
		defer func() {
			if !committed {
				rollbackOHLCVTransaction(ctx, tx)
			}
		}()
		n, insertErr := insertOHLCVSeriesPgTxContext(ctx, tx, fam, timeFrame, rows)
		if insertErr != nil {
			return n, insertErr
		}
		if err := ctx.Err(); err != nil {
			return n, NewDbErr(core.ErrDbExecFail, err)
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			return n, NewDbErr(core.ErrDbExecFail, commitErr)
		}
		committed = true
		return n, nil
	}
	return insertOHLCVSeriesPgTxContext(ctx, q.db, fam, timeFrame, rows)
}

func insertOHLCVSeriesPgTx(db DBTX, fam *BarFamily, timeFrame string, rows []*DataSeries) (int64, *errs.Error) {
	return insertOHLCVSeriesPgTxContext(context.Background(), db, fam, timeFrame, rows)
}

func insertOHLCVSeriesPgTxContext(ctx context.Context, db DBTX, fam *BarFamily, timeFrame string, rows []*DataSeries) (int64, *errs.Error) {
	tblName := fam.Table(timeFrame)
	fields := klineExtraFields(fam, rows)
	cols := fam.insertColumns("time", fields)
	newSrc := func() *iterForAddOHLCVSeriesPg {
		return &iterForAddOHLCVSeriesPg{rows: rows, fam: fam, fields: cols[2:]}
	}
	const savepoint = "banbot_kline_copy"
	if _, err := db.Exec(ctx, "SAVEPOINT "+savepoint); err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	success := false
	defer func() {
		if !success {
			cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
			defer cancel()
			if _, err := db.Exec(cleanup, "ROLLBACK TO SAVEPOINT "+savepoint); err == nil {
				_, _ = db.Exec(cleanup, "RELEASE SAVEPOINT "+savepoint)
			}
		}
	}()
	n, err := db.CopyFrom(ctx, pgx.Identifier{tblName}, cols, newSrc())
	if err != nil {
		if canceled := ctx.Err(); canceled != nil {
			return 0, NewDbErr(core.ErrDbExecFail, canceled)
		}
		if _, rollbackErr := db.Exec(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); rollbackErr != nil {
			return 0, NewDbErr(core.ErrDbExecFail, rollbackErr)
		}
		tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
		startMS := rows[0].TimeMS
		endMS := rows[len(rows)-1].TimeMS + tfMSecs
		sql := fmt.Sprintf("DELETE FROM %s WHERE sid = $1 AND time >= $2 AND time < $3", tblName)
		if _, delErr := db.Exec(ctx, sql, rows[0].Sid, startMS, endMS); delErr != nil {
			return 0, NewDbErr(core.ErrDbExecFail, delErr)
		}
		n, err = db.CopyFrom(ctx, pgx.Identifier{tblName}, cols, newSrc())
		if err != nil {
			return 0, NewDbErr(core.ErrDbExecFail, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	if _, releaseErr := db.Exec(ctx, "RELEASE SAVEPOINT "+savepoint); releaseErr != nil {
		return 0, NewDbErr(core.ErrDbExecFail, releaseErr)
	}
	success = true
	return n, nil
}

func ohlcvSeriesValues(row *DataSeries, sid int32) (*DataSeries, *errs.Error) {
	if row == nil {
		return nil, errs.NewMsg(core.ErrInvalidBars, "series row is nil")
	}
	if err := validateOHLCVSeries(row); err != nil {
		return nil, errs.New(core.ErrInvalidBars, err)
	}
	item := *row
	item.Sid = sid
	item.Values = make(map[string]any, len(row.Values))
	for key, value := range row.Values {
		item.Values[key] = value
	}
	return &item, nil
}

func validateOHLCVSeries(row *DataSeries) error {
	if row == nil {
		return fmt.Errorf("series event is nil")
	}
	for _, field := range []string{"open", "high", "low", "close", "volume"} {
		if _, err := row.FloatValue(field); err != nil {
			return err
		}
	}
	return nil
}

// klineExtraFields lists the extension columns carried by the rows: every key that is not a column of the
// family (see BarFamily.reserved), sorted.
func klineExtraFields(fam *BarFamily, rows []*DataSeries) []string {
	seen := make(map[string]bool)
	for _, row := range rows {
		for field := range row.Values {
			if !fam.reserved(field) && strings.TrimSpace(field) != "" {
				seen[field] = true
			}
		}
	}
	fields := make([]string, 0, len(seen))
	for field := range seen {
		fields = append(fields, field)
	}
	sort.Strings(fields)
	return fields
}

func questKlineExtraColumns(fam *BarFamily, columns []questTableColumn) []questTableColumn {
	result := make([]questTableColumn, 0, len(columns))
	for _, column := range columns {
		if strings.TrimSpace(column.Name) == "" || fam.reserved(column.Name) {
			continue
		}
		result = append(result, column)
	}
	return result
}

func buildQuestKlineAddColumnSQL(table string, column questTableColumn) (string, error) {
	if strings.TrimSpace(column.Name) == "" {
		return "", errors.New("questdb extension column has no name")
	}
	typeName := strings.TrimSpace(column.Type)
	if typeName == "" {
		return "", fmt.Errorf("questdb column %q has no type", column.Name)
	}
	for _, char := range typeName {
		if (char < 'a' || char > 'z') && (char < 'A' || char > 'Z') &&
			(char < '0' || char > '9') && char != '_' && char != ' ' {
			return "", fmt.Errorf("questdb column %q has invalid type %q", column.Name, column.Type)
		}
	}
	return fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s",
		quoteIdent(table), quoteIdent(column.Name), typeName), nil
}

// ensureQuestKlineExtraColumns adds to table the extension columns of columns (the schema of another table of
// the same family) it does not have yet.
func ensureQuestKlineExtraColumns(ctx context.Context, q *Queries, fam *BarFamily, table string, columns []questTableColumn) error {
	extraColumns := questKlineExtraColumns(fam, columns)
	if len(extraColumns) == 0 {
		return nil
	}
	existing, err := queryQuestTableColumns(ctx, q, table)
	if err != nil {
		return err
	}
	existingByName := make(map[string]questTableColumn, len(existing))
	for _, column := range existing {
		existingByName[column.Name] = column
	}
	for _, column := range extraColumns {
		if current, ok := existingByName[column.Name]; ok {
			if !strings.EqualFold(strings.TrimSpace(current.Type), strings.TrimSpace(column.Type)) {
				return fmt.Errorf("questdb extension column %q type mismatch: target=%q source=%q", column.Name, current.Type, column.Type)
			}
			continue
		}
		statement, err := buildQuestKlineAddColumnSQL(table, column)
		if err != nil {
			return err
		}
		if _, err := q.db.Exec(ctx, statement); err != nil && !isQuestDuplicateColumnErr(err) {
			return err
		}
		existingByName[column.Name] = column
	}
	return nil
}

func questKlineDataFields(columns []questTableColumn) []string {
	return questKlineDataFieldsForTime(columns, "ts")
}

func questKlineDataFieldsForTime(columns []questTableColumn, timeColumn string) []string {
	fields := make([]string, 0, len(columns))
	for _, column := range columns {
		switch column.Name {
		case "sid", "ts", "time", "end_ms":
			continue
		default:
			if column.Name == timeColumn {
				continue
			}
			fields = append(fields, column.Name)
		}
	}
	return fields
}

func buildQuestKlineAggregateQuery(table string, columns []questTableColumn) (string, []string, error) {
	timeColumn, _, err := questRewriteSchema(columns)
	if err != nil {
		return "", nil, err
	}
	if !questRewriteHasColumn(columns, "sid") {
		return "", nil, fmt.Errorf("questdb kline table %q has no sid column", table)
	}
	fields := questKlineDataFieldsForTime(columns, timeColumn)
	if len(fields) == 0 {
		return "", nil, fmt.Errorf("questdb kline table %q has no data columns", table)
	}
	selectCols := append([]string{fmt.Sprintf("cast(%s as long)/1000", quoteIdent(timeColumn))}, quoteSeriesFields(fields)...)
	return fmt.Sprintf(`SELECT %s
FROM %s
WHERE %s = $1 AND %s >= $2 AND %s < $3
ORDER BY %s`, strings.Join(selectCols, ", "), quoteIdent(table), quoteIdent("sid"), quoteIdent(timeColumn), quoteIdent(timeColumn), quoteIdent(timeColumn)), fields, nil
}

func normalizeOHLCVSeries(rows []*DataSeries, sid int32) ([]*DataSeries, *errs.Error) {
	values := make([]*DataSeries, 0, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		item, err := ohlcvSeriesValues(row, sid)
		if err != nil {
			return nil, err
		}
		values = append(values, item)
	}
	return values, nil
}

type iterForAddOHLCVSeriesPg struct {
	rows   []*DataSeries
	fam    *BarFamily
	fields []string // the family columns followed by the extension columns of the batch
	idx    int
}

func (r *iterForAddOHLCVSeriesPg) Next() bool {
	r.idx++
	return r.idx <= len(r.rows)
}

func (r *iterForAddOHLCVSeriesPg) Values() ([]interface{}, error) {
	row := r.rows[r.idx-1]
	values := make([]interface{}, 0, 2+len(r.fields))
	values = append(values, row.Sid, row.TimeMS)
	for _, field := range r.fields {
		values = append(values, r.fam.writeValue(row.Values, field))
	}
	return values, nil
}

func (r *iterForAddOHLCVSeriesPg) Err() error {
	return nil
}
