package orm

import (
	"github.com/banbox/banbot/calendar"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

type historicalCoverageInterval struct {
	StartMS int64
	StopMS  int64
}

type historicalListingPrefix struct {
	bucketStartMS  int64
	minuteStartMS  int64
	storageStartMS int64
	storageTF      string
}

type seriesFieldsReader func(startMS, endMS int64, limit int, withUnFinish bool) ([]*AdjInfo, []*DataSeries, *errs.Error)

type historicalSeriesFieldsReader func(startMS, endMS int64, limit int, withUnFinish,
	reverse bool,
) ([]*AdjInfo, []*DataSeries, *errs.Error)

type coverageQueryOptions struct {
	nowMS          int64
	timeRangeEndMS int64
	strict         bool
}

func legacyCoverageQueryOptions() coverageQueryOptions {
	options := LegacyKlineRuntimeOptions()
	return coverageQueryOptions{
		nowMS:          options.nowMS(),
		timeRangeEndMS: options.TimeRangeEndMS,
		strict:         options.StrictReplay,
	}
}

func coverageQueryOptionsFromKline(options KlineRuntimeOptions) coverageQueryOptions {
	return coverageQueryOptions{
		nowMS:          options.nowMS(),
		timeRangeEndMS: options.TimeRangeEndMS,
		strict:         options.StrictReplay,
	}
}

func historicalCoverageForQuery(symbol string) *config.HistoricalCoverageConfig {
	return historicalCoverageForQueryWithOptions(symbol, LegacyKlineRuntimeOptions())
}

func historicalCoverageForQueryWithOptions(symbol string, options KlineRuntimeOptions) *config.HistoricalCoverageConfig {
	if !options.strictHistoricalReplay() || options.HistoricalCoverage == nil {
		return nil
	}
	coverage := options.HistoricalCoverage
	result := &config.HistoricalCoverageConfig{
		BaselineEndMS:         coverage.BaselineEndMS,
		HistoricalResultEndMS: coverage.HistoricalResultEndMS,
	}
	if timeframes := coverage.Bars[symbol]; len(timeframes) > 0 {
		result.Bars = map[string]map[string][]config.HistoricalCoverageRange{symbol: timeframes}
	}
	if coverage.PhysicalBars != nil {
		result.PhysicalBars = map[string]map[string][]config.HistoricalCoverageRange{
			symbol: coverage.PhysicalBars[symbol],
		}
	}
	if coverage.ListingPrefixes != nil {
		result.ListingPrefixes = map[string]map[string][]config.HistoricalCoverageRange{
			symbol: coverage.ListingPrefixes[symbol],
		}
	}
	return result
}

// validateHistoricalCoverageFields accepts only the columns of the instrument's bar family (the default family
// when none is given): coverage proofs exist for the stored family columns, not for extension columns.
func validateHistoricalCoverageFields(coverage *config.HistoricalCoverageConfig, fields []string, fams ...*BarFamily) *errs.Error {
	if coverage == nil {
		return nil
	}
	fam := BarFamilyFor("", "")
	if len(fams) > 0 && fams[0] != nil {
		fam = fams[0]
	}
	for _, field := range fam.ResolveFields(fields) {
		if !fam.Has(field) {
			return errs.NewMsg(core.ErrBadConfig,
				"historical coverage has no physical field proof for %q", field)
		}
	}
	return nil
}

func historicalCoverageIntervals(coverage *config.HistoricalCoverageConfig, symbol, timeframe string,
	startMS, endMS int64,
) []historicalCoverageInterval {
	return historicalCoverageIntervalsWithOptions(coverage, symbol, timeframe, startMS, endMS,
		legacyCoverageQueryOptions())
}

func historicalCoverageIntervalsWithOptions(coverage *config.HistoricalCoverageConfig, symbol, timeframe string,
	startMS, endMS int64, options coverageQueryOptions,
) []historicalCoverageInterval {
	if coverage == nil {
		return nil
	}
	if endMS == 0 {
		endMS = options.nowMS
	}
	if options.timeRangeEndMS > 0 {
		endMS = min(endMS, options.timeRangeEndMS)
	}
	if endMS <= startMS {
		return nil
	}
	intervals := make([]historicalCoverageInterval, 0)
	if timeframes := coverage.Bars[symbol]; timeframes != nil {
		for _, item := range timeframes[timeframe] {
			start := max(startMS, item.StartMS)
			stop := min(endMS, item.StopMS, coverage.BaselineEndMS)
			if stop > start {
				intervals = append(intervals, historicalCoverageInterval{StartMS: start, StopMS: stop})
			}
		}
	}
	if endMS > coverage.BaselineEndMS && historicalCoverageHasTimeframe(coverage, symbol, timeframe) {
		start := max(startMS, coverage.BaselineEndMS)
		if endMS > start {
			intervals = append(intervals, historicalCoverageInterval{StartMS: start, StopMS: endMS})
		}
	}
	slices.SortFunc(intervals, func(left, right historicalCoverageInterval) int {
		if left.StartMS < right.StartMS {
			return -1
		}
		if left.StartMS > right.StartMS {
			return 1
		}
		return 0
	})
	merged := intervals[:0]
	for _, item := range intervals {
		if len(merged) == 0 || item.StartMS > merged[len(merged)-1].StopMS {
			merged = append(merged, item)
			continue
		}
		merged[len(merged)-1].StopMS = max(merged[len(merged)-1].StopMS, item.StopMS)
	}
	return merged
}

func historicalCoverageHasTimeframe(coverage *config.HistoricalCoverageConfig, symbol, timeframe string) bool {
	if coverage == nil {
		return false
	}
	timeframes := coverage.Bars[symbol]
	_, exists := timeframes[timeframe]
	return exists
}

func historicalPhysicalCoverageIntervals(coverage *config.HistoricalCoverageConfig, symbol, timeframe, consumerTimeframe string,
	startMS, endMS int64,
) []historicalCoverageInterval {
	return historicalPhysicalCoverageIntervalsWithOptions(coverage, symbol, timeframe, consumerTimeframe,
		startMS, endMS, legacyCoverageQueryOptions())
}

func historicalPhysicalCoverageIntervalsWithOptions(coverage *config.HistoricalCoverageConfig, symbol, timeframe, consumerTimeframe string,
	startMS, endMS int64, options coverageQueryOptions,
) []historicalCoverageInterval {
	if coverage == nil {
		return historicalCoverageIntervalsWithOptions(nil, symbol, timeframe, startMS, endMS, options)
	}
	if coverage.PhysicalBars == nil {
		if endMS == 0 {
			endMS = options.nowMS
		}
		if options.timeRangeEndMS > 0 {
			endMS = min(endMS, options.timeRangeEndMS)
		}
		if endMS <= startMS {
			return nil
		}
		intervals := historicalCoverageIntervalsWithOptions(coverage, symbol, timeframe, startMS,
			min(endMS, coverage.BaselineEndMS), options)
		// A direct request for the physical/storage timeframe must remain
		// bounded by the archived baseline.  Only a derived consumer request
		// may use its authorized consumer coverage to extend the physical tail.
		if timeframe == consumerTimeframe {
			bounded := intervals[:0]
			for _, item := range intervals {
				if item.StartMS >= coverage.BaselineEndMS {
					continue
				}
				item.StopMS = min(item.StopMS, coverage.BaselineEndMS)
				if item.StopMS > item.StartMS {
					bounded = append(bounded, item)
				}
			}
			return bounded
		}
		if endMS > coverage.BaselineEndMS &&
			historicalCoverageHasTimeframe(coverage, symbol, timeframe) &&
			historicalCoverageHasTimeframe(coverage, symbol, consumerTimeframe) {
			start := max(startMS, coverage.BaselineEndMS)
			if endMS > start {
				intervals = append(intervals, historicalCoverageInterval{StartMS: start, StopMS: endMS})
			}
		}
		return intervals
	}
	if endMS == 0 {
		endMS = options.nowMS
	}
	if options.timeRangeEndMS > 0 {
		endMS = min(endMS, options.timeRangeEndMS)
	}
	if endMS <= startMS {
		return nil
	}
	intervals := make([]historicalCoverageInterval, 0)
	for _, item := range coverage.PhysicalBars[symbol][timeframe] {
		start := max(startMS, item.StartMS)
		stop := min(endMS, item.StopMS, coverage.BaselineEndMS)
		if stop > start {
			intervals = append(intervals, historicalCoverageInterval{StartMS: start, StopMS: stop})
		}
	}
	if timeframe != consumerTimeframe && endMS > coverage.BaselineEndMS && historicalCoverageHasTimeframe(coverage, symbol, consumerTimeframe) {
		start := max(startMS, coverage.BaselineEndMS)
		if endMS > start {
			intervals = append(intervals, historicalCoverageInterval{StartMS: start, StopMS: endMS})
		}
	}
	return intervals
}

func historicalPhysicalCoverageBounds(coverage *config.HistoricalCoverageConfig, symbol, timeframe string,
	startMS, endMS int64,
) (int64, int64, bool, *errs.Error) {
	return historicalPhysicalCoverageBoundsWithListingPrefixWithOptions(coverage, symbol, timeframe, startMS, endMS, false,
		legacyCoverageQueryOptions())
}

func historicalPhysicalCoverageBoundsWithListingPrefix(coverage *config.HistoricalCoverageConfig,
	symbol, timeframe string, startMS, endMS int64, hasListingPrefix bool,
) (int64, int64, bool, *errs.Error) {
	return historicalPhysicalCoverageBoundsWithListingPrefixWithOptions(coverage, symbol, timeframe, startMS, endMS,
		hasListingPrefix, legacyCoverageQueryOptions())
}

func historicalPhysicalCoverageBoundsWithListingPrefixWithOptions(coverage *config.HistoricalCoverageConfig,
	symbol, timeframe string, startMS, endMS int64, hasListingPrefix bool, options coverageQueryOptions,
) (int64, int64, bool, *errs.Error) {
	if coverage == nil {
		return startMS, endMS, false, nil
	}
	storageTF, err := PhysicalKlineStorageTimeframe(timeframe)
	if err != nil {
		return 0, 0, false, err
	}
	if storageTF == timeframe {
		return startMS, endMS, false, nil
	}
	consumerSecs, tfErr := utils2.TFToSecSafe(timeframe)
	if tfErr != nil || consumerSecs <= 0 {
		return 0, 0, true, errs.NewMsg(core.ErrInvalidTF, "invalid timeframe: %s", timeframe)
	}
	consumerStepMS := int64(consumerSecs * 1000)
	intervals := historicalPhysicalCoverageIntervalsWithOptions(coverage, symbol, storageTF, timeframe, 0, endMS, options)
	intervals = append(intervals, historicalListingPrefixIntervalsWithOptions(coverage, symbol, storageTF, 0, endMS, options)...)
	slices.SortFunc(intervals, func(left, right historicalCoverageInterval) int {
		if left.StartMS < right.StartMS {
			return -1
		}
		if left.StartMS > right.StartMS {
			return 1
		}
		return 0
	})
	merged := intervals[:0]
	for _, item := range intervals {
		if len(merged) == 0 || item.StartMS > merged[len(merged)-1].StopMS {
			merged = append(merged, item)
			continue
		}
		merged[len(merged)-1].StopMS = max(merged[len(merged)-1].StopMS, item.StopMS)
	}
	intervals = merged
	matches := intervals[:0]
	for _, item := range intervals {
		if item.StopMS <= startMS || item.StartMS >= endMS {
			continue
		}
		matches = append(matches, item)
	}
	startsTooLate := len(matches) == 1 && matches[0].StartMS >= startMS+consumerStepMS
	if hasListingPrefix && len(matches) == 1 {
		startsTooLate = matches[0].StartMS > startMS+consumerStepMS
	}
	if len(matches) != 1 || matches[0].StopMS < endMS || startsTooLate {
		return 0, 0, true, errs.NewMsg(core.ErrBadConfig,
			"derived historical coverage requires exactly one matching continuous physical segment for %s %s [%d,%d) via %s",
			symbol, timeframe, startMS, endMS, storageTF)
	}
	return max(startMS, matches[0].StartMS), endMS, true, nil
}

func readHistoricalCoverageSeries(coverage *config.HistoricalCoverageConfig, exs *Instrument, timeframe string,
	startMS, endMS int64, limit int, withUnFinish bool, read historicalSeriesFieldsReader,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	return readHistoricalCoverageSeriesWithOptions(coverage, exs, timeframe, startMS, endMS, limit,
		withUnFinish, read, legacyCoverageQueryOptions())
}

func readHistoricalCoverageSeriesWithOptions(coverage *config.HistoricalCoverageConfig, exs *Instrument, timeframe string,
	startMS, endMS int64, limit int, withUnFinish bool, read historicalSeriesFieldsReader,
	options coverageQueryOptions, exchange ...banexg.BanExchange,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	symbol := exs.Symbol
	intervals := historicalCoverageIntervalsWithOptions(coverage, symbol, timeframe, startMS, endMS, options)
	intervals = extendLegacyListingCoverageWithOptions(coverage, exs, timeframe, startMS, intervals, options, exchange...)
	return readHistoricalCoverageIntervals(coverage, exs, timeframe, startMS, endMS, limit,
		withUnFinish, intervals, read)
}

func readHistoricalCoverageIntervals(_ *config.HistoricalCoverageConfig, exs *Instrument, timeframe string,
	startMS, endMS int64, limit int, withUnFinish bool, intervals []historicalCoverageInterval,
	read historicalSeriesFieldsReader,
) ([]*AdjInfo, []*DataSeries, *errs.Error) {
	if exs == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "historical coverage read requires a symbol")
	}
	if len(intervals) == 0 {
		return nil, nil, nil
	}
	if limit <= 0 {
		var adjs []*AdjInfo
		var result []*DataSeries
		for index, item := range intervals {
			partAdjs, rows, err := read(item.StartMS, item.StopMS, 0,
				withUnFinish && index == len(intervals)-1, false)
			if err != nil {
				return nil, nil, err
			}
			if adjs == nil {
				adjs = partAdjs
			}
			result = append(result, filterSeriesInterval(rows, item)...)
		}
		return adjs, result, nil
	}
	var adjs []*AdjInfo
	result := make([]*DataSeries, 0, limit)
	if startMS == 0 {
		for index := len(intervals) - 1; index >= 0 && len(result) < limit; index-- {
			item := intervals[index]
			partAdjs, rows, err := read(item.StartMS, item.StopMS, limit-len(result),
				withUnFinish && index == len(intervals)-1, true)
			if err != nil {
				return nil, nil, err
			}
			if adjs == nil {
				adjs = partAdjs
			}
			rows = filterSeriesInterval(rows, item)
			result = append(rows, result...)
		}
		if len(result) > limit {
			result = result[len(result)-limit:]
		}
		return adjs, result, nil
	}
	for index, item := range intervals {
		partAdjs, rows, err := read(item.StartMS, item.StopMS, limit-len(result),
			withUnFinish && index == len(intervals)-1, false)
		if err != nil {
			return nil, nil, err
		}
		if adjs == nil {
			adjs = partAdjs
		}
		result = append(result, filterSeriesInterval(rows, item)...)
		if len(result) >= limit {
			return adjs, result[:limit], nil
		}
	}
	return adjs, result, nil
}

func extendLegacyListingCoverage(coverage *config.HistoricalCoverageConfig, exs *Instrument, timeframe string,
	requestedStartMS int64, intervals []historicalCoverageInterval,
) []historicalCoverageInterval {
	return extendLegacyListingCoverageWithOptions(coverage, exs, timeframe, requestedStartMS, intervals,
		legacyCoverageQueryOptions())
}

func extendLegacyListingCoverageWithOptions(coverage *config.HistoricalCoverageConfig, exs *Instrument, timeframe string,
	requestedStartMS int64, intervals []historicalCoverageInterval, options coverageQueryOptions,
	exchange ...banexg.BanExchange,
) []historicalCoverageInterval {
	prefix, ok := legacyListingPrefixProofWithOptions(coverage, exs, timeframe, requestedStartMS, intervals, options, exchange...)
	if !ok {
		return intervals
	}
	result := slices.Clone(intervals)
	result[0].StartMS = prefix.bucketStartMS
	return result
}

func legacyListingPrefixProof(coverage *config.HistoricalCoverageConfig, exs *Instrument, timeframe string,
	requestedStartMS int64, intervals []historicalCoverageInterval,
) (historicalListingPrefix, bool) {
	return legacyListingPrefixProofWithOptions(coverage, exs, timeframe, requestedStartMS, intervals,
		legacyCoverageQueryOptions())
}

func legacyListingPrefixProofWithOptions(coverage *config.HistoricalCoverageConfig, exs *Instrument, timeframe string,
	requestedStartMS int64, intervals []historicalCoverageInterval, options coverageQueryOptions,
	exchange ...banexg.BanExchange,
) (historicalListingPrefix, bool) {
	if !options.strict || coverage == nil || exs == nil || exs.ListMs <= 0 || len(intervals) == 0 {
		return historicalListingPrefix{}, false
	}
	// Listing-prefix proofs reason on the fixed-length epoch grid of round-the-clock markets.
	if !exs.Calendar().Full() {
		return historicalListingPrefix{}, false
	}
	storageTF, err := PhysicalKlineStorageTimeframe(timeframe)
	if err != nil {
		return historicalListingPrefix{}, false
	}
	consumerSecs, tfErr := utils2.TFToSecSafe(timeframe)
	if tfErr != nil || consumerSecs <= 0 {
		return historicalListingPrefix{}, false
	}
	consumerStepMS := int64(consumerSecs * 1000)
	_, consumerOffsetSecs := utils2.GetTfAlignOrigin(consumerSecs)
	consumerOffsetMS := int64(consumerOffsetSecs * 1000)
	bucketStart := alignPhysicalKlineFloor(exs.ListMs, consumerStepMS, consumerOffsetMS)
	fullStart := alignPhysicalKlineCeil(exs.ListMs, consumerStepMS, consumerOffsetMS)
	ranges := coverage.Bars[exs.Symbol][timeframe]
	if bucketStart >= exs.ListMs || requestedStartMS > bucketStart || len(ranges) == 0 ||
		intervals[0].StartMS != ranges[0].StartMS ||
		ranges[0].StartMS <= bucketStart || ranges[0].StartMS > fullStart {
		return historicalListingPrefix{}, false
	}
	minuteStart := alignPhysicalKlineCeil(exs.ListMs, 60_000, 0)
	if historicalListingPrefixStartsBeforeWithOptions(coverage, exs.Symbol, "1m", minuteStart, fullStart, options) {
		return historicalListingPrefix{}, false
	}
	minutes := historicalListingPrefixIntervalsWithOptions(coverage, exs.Symbol, "1m", minuteStart, fullStart, options)
	if len(minutes) != 1 || minutes[0].StartMS < minuteStart || minutes[0].StartMS >= fullStart ||
		minutes[0].StopMS < fullStart {
		return historicalListingPrefix{}, false
	}
	minuteStart = minutes[0].StartMS
	storageSecs, storageErr := utils2.TFToSecSafe(storageTF)
	if storageErr != nil || storageSecs <= 0 {
		return historicalListingPrefix{}, false
	}
	storageStepMS := int64(storageSecs * 1000)
	storageOffsetMS := int64(0)
	storageStart := alignPhysicalKlineCeil(exs.ListMs, storageStepMS, storageOffsetMS)
	if storageTF != timeframe && storageStart < fullStart {
		if historicalListingPrefixStartsBeforeWithOptions(coverage, exs.Symbol, storageTF, storageStart, fullStart, options) {
			return historicalListingPrefix{}, false
		}
		physical := historicalListingPrefixIntervalsWithOptions(coverage, exs.Symbol, storageTF, storageStart, fullStart, options)
		if len(physical) != 1 || physical[0].StartMS < storageStart || physical[0].StartMS >= fullStart ||
			physical[0].StopMS < fullStart {
			return historicalListingPrefix{}, false
		}
		storageStart = physical[0].StartMS
	}
	return historicalListingPrefix{
		bucketStartMS:  bucketStart,
		minuteStartMS:  minuteStart,
		storageStartMS: storageStart,
		storageTF:      storageTF,
	}, true
}

func historicalListingPrefixIntervals(coverage *config.HistoricalCoverageConfig, symbol, timeframe string,
	startMS, endMS int64,
) []historicalCoverageInterval {
	return historicalListingPrefixIntervalsWithOptions(coverage, symbol, timeframe, startMS, endMS,
		legacyCoverageQueryOptions())
}

func historicalListingPrefixIntervalsWithOptions(coverage *config.HistoricalCoverageConfig, symbol, timeframe string,
	startMS, endMS int64, options coverageQueryOptions,
) []historicalCoverageInterval {
	if coverage == nil {
		return nil
	}
	prefixes := coverage.ListingPrefixes
	if prefixes == nil {
		prefixes = coverage.Bars
	}
	if endMS == 0 {
		endMS = options.nowMS
	}
	if options.timeRangeEndMS > 0 {
		endMS = min(endMS, options.timeRangeEndMS)
	}
	endMS = min(endMS, coverage.BaselineEndMS)
	if endMS <= startMS {
		return nil
	}
	intervals := make([]historicalCoverageInterval, 0, len(prefixes[symbol][timeframe]))
	for _, item := range prefixes[symbol][timeframe] {
		start, stop := max(startMS, item.StartMS), min(endMS, item.StopMS)
		if stop > start {
			intervals = append(intervals, historicalCoverageInterval{StartMS: start, StopMS: stop})
		}
	}
	return intervals
}

func historicalListingPrefixStartsBefore(coverage *config.HistoricalCoverageConfig, symbol, timeframe string,
	startMS, endMS int64,
) bool {
	return historicalListingPrefixStartsBeforeWithOptions(coverage, symbol, timeframe, startMS, endMS,
		legacyCoverageQueryOptions())
}

func historicalListingPrefixStartsBeforeWithOptions(coverage *config.HistoricalCoverageConfig, symbol, timeframe string,
	startMS, endMS int64, _ coverageQueryOptions,
) bool {
	if coverage == nil || endMS <= startMS {
		return false
	}
	prefixes := coverage.ListingPrefixes
	if prefixes == nil {
		prefixes = coverage.Bars
	}
	for _, item := range prefixes[symbol][timeframe] {
		if item.StopMS > startMS && item.StartMS < endMS && item.StartMS < startMS {
			return true
		}
	}
	return false
}

func prependHistoricalListingPrefix(exs *Instrument, prefix historicalListingPrefix,
	minuteRows, storageRows []*DataSeries, exchange ...banexg.BanExchange,
) ([]*DataSeries, *errs.Error) {
	if prefix.minuteStartMS >= prefix.storageStartMS {
		return storageRows, nil
	}
	const minuteMS = int64(60_000)
	expectedMS := prefix.minuteStartMS
	for _, row := range minuteRows {
		if row == nil || row.TimeMS != expectedMS {
			return nil, errs.NewMsg(core.ErrBadConfig,
				"historical listing prefix requires continuous physical 1m rows for %s [%d,%d)",
				exs.Symbol, prefix.minuteStartMS, prefix.storageStartMS)
		}
		expectedMS += minuteMS
	}
	if expectedMS != prefix.storageStartMS {
		return nil, errs.NewMsg(core.ErrBadConfig,
			"historical listing prefix requires continuous physical 1m rows for %s [%d,%d)",
			exs.Symbol, prefix.minuteStartMS, prefix.storageStartMS)
	}
	storageSecs, err := utils2.TFToSecSafe(prefix.storageTF)
	if err != nil || storageSecs <= 0 {
		return nil, errs.NewMsg(core.ErrInvalidTF, "invalid historical storage timeframe: %s", prefix.storageTF)
	}
	storageMS := int64(storageSecs * 1000)
	aggregated, finished, aggErr := ResampleDataSeries(exs, prefix.storageTF, minuteRows, nil,
		storageMS, 0, minuteMS, calendar.FullDay, false)
	wantTimeMS := alignPhysicalKlineFloor(prefix.minuteStartMS, storageMS, 0)
	if aggErr != nil || !finished || len(aggregated) != 1 || aggregated[0].TimeMS != wantTimeMS {
		return nil, errs.NewMsg(core.ErrInvalidBars,
			"unable to aggregate historical listing prefix for %s %s [%d,%d): %v",
			exs.Symbol, prefix.storageTF, prefix.minuteStartMS, prefix.storageStartMS, aggErr)
	}
	result := make([]*DataSeries, 0, len(storageRows)+1)
	result = append(result, aggregated[0])
	if len(storageRows) > 0 && storageRows[0] != nil && storageRows[0].TimeMS == aggregated[0].TimeMS {
		storageRows = storageRows[1:]
	}
	result = append(result, storageRows...)
	return result, nil
}

// HistoricalCoverageAllows preserves a physically proved partial listing
// bucket that starts before the exchange listing timestamp.
func HistoricalCoverageAllows(coverage *config.HistoricalCoverageConfig, exs *Instrument,
	timeframe string, timeMS int64,
) bool {
	return HistoricalCoverageAllowsWithOptions(coverage, exs, timeframe, timeMS, LegacyKlineRuntimeOptions())
}

// HistoricalCoverageAllowsWithOptions evaluates one runtime's coverage proof
// without consulting package-level mode, clock, or time-range state.
func HistoricalCoverageAllowsWithOptions(coverage *config.HistoricalCoverageConfig, exs *Instrument,
	timeframe string, timeMS int64, options KlineRuntimeOptions,
) bool {
	if coverage == nil || coverage.AllowsWithEnd(timeframe, timeMS, options.TimeRangeEndMS) {
		return true
	}
	if exs == nil {
		return false
	}
	queryOptions := coverageQueryOptionsFromKline(options)
	if !queryOptions.strict {
		return false
	}
	intervals := historicalCoverageIntervalsWithOptions(coverage, exs.Symbol, timeframe, 0, coverage.BaselineEndMS, queryOptions)
	intervals = extendLegacyListingCoverageWithOptions(coverage, exs, timeframe, 0, intervals, queryOptions)
	return len(intervals) > 0 && timeMS >= intervals[0].StartMS && timeMS < intervals[0].StopMS
}

func filterSeriesInterval(rows []*DataSeries, interval historicalCoverageInterval) []*DataSeries {
	return slices.DeleteFunc(slices.Clone(rows), func(row *DataSeries) bool {
		return row == nil || row.TimeMS < interval.StartMS || row.TimeMS >= interval.StopMS
	})
}
