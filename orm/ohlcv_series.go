package orm

import (
	"fmt"
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banexg/errs"
)

func (evt *DataSeries) BatchTimeMS() int64 {
	if evt == nil {
		return 0
	}
	return evt.TimeMS
}

// resampleOHLCVSeries preserves the K-line-specific aggregation contract while
// keeping the query and feeder paths in DataSeries form.
func resampleOHLCVSeries(state SymbolSource, exs *Instrument, tf string, rows, prev []*DataSeries, toTFMS int64,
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
		timeAlign, timeEnd := cal.Bind(toTFMS).Slot(shiftMS, row.TimeMS)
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
	// A bucket still open is always kept: its bars may be handed over one at a time, so a quiet start says nothing yet.
	done := big != nil && fromTFMS > 0 && cal.Bind(toTFMS).SlotDone(cal.Bind(fromTFMS), shiftMS, rows[len(rows)-1].TimeMS, big.TimeMS)
	if big != nil && (fromTFMS > 0 && !done || keepOHLCVBucket(big, aggCnt, aggNum)) {
		big.aggRows = append([]*DataSeries(nil), bucketRows...)
		result = append(result, big)
	}
	lastFinished := false
	if fromTFMS > 0 && len(result) > 0 {
		lastFinished = cal.Bind(toTFMS).SlotDone(cal.Bind(fromTFMS), shiftMS, rows[len(rows)-1].TimeMS, result[len(result)-1].TimeMS)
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
func OHLCVBucketStep(row *DataSeries, preFire float64, to, from calendar.Grid) (bucketStart int64, finishes, ok bool) {
	if row == nil || to.TF() <= 0 || from.TF() <= 0 || ValidateOHLCVSeries(row) != nil {
		return 0, false, false
	}
	shiftMS := int64(float64(to.TF()) * preFire)
	bucketStart, _ = to.Slot(shiftMS, row.TimeMS)
	return bucketStart, to.SlotDone(from, shiftMS, row.TimeMS, bucketStart), true
}

func cloneOHLCVSeries(state SymbolSource, row *DataSeries, exs *Instrument, tf string, toTFMS int64, isWarmUp bool) (*DataSeries, error) {
	if row == nil {
		return nil, fmt.Errorf("series event is nil")
	}
	if err := ValidateOHLCVSeries(row); err != nil {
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
	dstVolume, valueErr := dst.VolumeValue()
	if valueErr != nil {
		return valueErr
	}
	// Open, high, low and close of a bar come from the source bars that traded, as venues publish them: a bar
	// without a trade only repeats the previous close. A bucket without any trade keeps its source bars' prices.
	traded := srcVolume > 0
	if traded && dstVolume == 0 {
		putFloat(dst.Values, src.Values, "open", srcOpen)
		putFloat(dst.Values, src.Values, "high", srcHigh)
		putFloat(dst.Values, src.Values, "low", srcLow)
	} else if traded || dstVolume == 0 {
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
	if traded || dstVolume == 0 {
		putFloat(dst.Values, src.Values, "close", srcClose)
	}
	if traded {
		dst.Values["volume"] = dstVolume + srcVolume
	}
	ins := dst.Ins
	if ins == nil {
		ins = src.Ins
	}
	for _, field := range ins.BarFamily().Extra {
		// a bar without a trade adds nothing to the sums but still carries states such as open interest
		if traded || field.AggRuleOf != BarAggSum {
			mergeBarField(dst.Values, src.Values, field)
		}
	}
	return nil
}

// mergeBarField folds the value of one family column of a source bar into the bucket by the column's
// aggregation rule. A ZeroFill sum is always present (missing counts as zero); for every other column NULL and
// missing source values are skipped, so a bucket whose sources are all NULL stays NULL.
func mergeBarField(dst, src map[string]any, field *BarField) {
	name := field.Name
	if field.AggRuleOf == BarAggSum && field.ZeroFill {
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
	switch field.AggRuleOf {
	case BarAggLast:
		dst[name] = srcVal
	case BarAggFirst:
		if dstVal == nil {
			dst[name] = srcVal
		}
	case BarAggSum, BarAggMax, BarAggMin:
		if dstVal == nil {
			dst[name] = srcVal
			return
		}
		if field.Type == "int" {
			a, _ := seriesIntValueDefault(dst, name)
			b, _ := seriesIntValueDefault(src, name)
			switch field.AggRuleOf {
			case BarAggSum:
				a += b
			case BarAggMax:
				a = max(a, b)
			default:
				a = min(a, b)
			}
			dst[name] = a
			return
		}
		a, _ := seriesFloatValueDefault(dst, name)
		b, _ := seriesFloatValueDefault(src, name)
		switch field.AggRuleOf {
		case BarAggSum:
			a += b
		case BarAggMax:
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
			if !fam.Reserved(key) {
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
		if fam.Reserved(field.Name) {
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

// IsStoredKlineTimeframe reports whether the timeframe has its own physical table.
func IsStoredKlineTimeframe(timeframe string) bool {
	return IsAggTimeframe(timeframe)
}

// StoredKlineTimeframes lists the physically stored K-line timeframes in ascending order.
func StoredKlineTimeframes() []string {
	out := make([]string, 0, len(AggList))
	for _, agg := range AggList {
		out = append(out, agg.TimeFrame)
	}
	return out
}

func ValidateOHLCVSeries(row *DataSeries) error {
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
