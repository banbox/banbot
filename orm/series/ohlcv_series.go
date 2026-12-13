package series

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/adjust"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

func KLinesToSeries(exs *orm.Instrument, tf string, bars []*banexg.Kline, adj *orm.AdjInfo, isWarmUp, closed bool) []*orm.DataSeries {
	rows := make([]*orm.DataSeries, 0, len(bars))
	for _, bar := range bars {
		if row := orm.NewDataSeriesFromKline(exs, tf, bar, adj, isWarmUp, closed); row != nil {
			rows = append(rows, row)
		}
	}
	return rows
}

// SeriesToKLines projects OHLCV-shaped series into the legacy Kline boundary.
// It fails on the first invalid row and does not silently drop data.
func SeriesToKLines(rows []*orm.DataSeries, exs *orm.Instrument) ([]*banexg.Kline, error) {
	klines := make([]*banexg.Kline, len(rows))
	values := make([]banexg.Kline, len(rows))
	for i, row := range rows {
		_, fields, err := row.ResolveOHLCV(exs)
		if err != nil {
			return nil, err
		}
		values[i] = fields.KlineValue(row.TimeMS)
		klines[i] = &values[i]
	}
	return klines, nil
}

// klineAggregateCoreFields are the columns the K-line aggregation needs on every
// source row: bucket validity (volume > 0) and the open/high/low/close merge
// depend on all of them, whatever subset the consumer projects.
var klineAggregateCoreFields = []string{"open", "high", "low", "close", "volume"}

// ValidateKlineTimeframe accepts the stored timeframes and every timeframe that a
// stored one divides exactly (queried by aggregation, the same rule as the
// time-series engine: queryHyper/getSubTf). Anything else is rejected with the
// supported set spelled out.
func ValidateKlineTimeframe(timeframe string) error {
	secs, err := utils2.TFToSecSafe(timeframe)
	if err != nil || secs <= 0 {
		return fmt.Errorf("invalid K-line timeframe %q", timeframe)
	}
	if orm.IsStoredKlineTimeframe(timeframe) {
		return nil
	}
	if subTF, _ := orm.GetSubTf(timeframe); subTF != "" {
		return nil
	}
	return fmt.Errorf("K-line timeframe %q is neither stored (%s) nor an exact multiple of a stored one (aggregated at query time, e.g. 30m 2h 4h 8h 12h 3d)",
		timeframe, strings.Join(orm.StoredKlineTimeframes(), ", "))
}

// aggregationQueryFields widens a projection with the aggregation core fields
// when the timeframe is built by aggregation. widened is true when the result
// carries columns the caller did not ask for (removed again after resampling).
func aggregationQueryFields(fam *orm.BarFamily, timeframe string, fields []string) (query []string, widened bool) {
	fields = fam.ResolveFields(fields)
	if orm.IsStoredKlineTimeframe(timeframe) {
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
func projectSeriesFields(rows []*orm.DataSeries, fields []string) {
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

// ReadOrder is the direction a stored series window is read in. Rows are always returned ascending.
type ReadOrder uint8

const (
	// ReadAuto reads the newest rows of the window first when it has no start and a limit (the newest N bars),
	// else the oldest.
	ReadAuto ReadOrder = iota
	ReadForward
	ReadReverse
)

// ReadRequest selects the stored series of one instrument.
type ReadRequest struct {
	Ins       *orm.Instrument
	TimeFrame string
	// Fields are the columns to return; empty selects every column of the instrument's family.
	Fields  []string
	StartMS int64
	EndMS   int64
	// Limit bounds the number of rows (0: unbounded).
	Limit int
	// WithUnfinished appends the bar still being formed.
	WithUnfinished bool
	// Raw reads the stored series as it is, without the historical coverage policy.
	Raw   bool
	Order ReadOrder
}

func (r *ReadRequest) reverse() bool {
	switch r.Order {
	case ReadForward:
		return false
	case ReadReverse:
		return true
	}
	return r.StartMS == 0 && r.Limit > 0
}

// Read returns the stored series selected by req, ascending by time. An aggregated timeframe is resampled from
// its stored sub-timeframe, which needs the full OHLCV columns even when req projects only some of them.
func (q Store) Read(ctx context.Context, req ReadRequest) ([]*orm.DataSeries, *errs.Error) {
	if err := ctx.Err(); err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	q.Queries = q.WithReadContext(ctx)
	exs := req.Ins
	if req.Raw {
		return q.readStored(ctx, req, req.reverse())
	}
	options, optionsErr := q.RequireExplicitKlineRuntime()
	if optionsErr != nil {
		return nil, optionsErr
	}
	coverage := HistoricalCoverageForQueryWithOptions(exs.Symbol, options)
	if err := validateHistoricalCoverageFields(coverage, req.Fields, exs.BarFamily()); err != nil {
		return nil, err
	}
	if coverage == nil {
		return q.readStored(ctx, req, req.reverse())
	}
	read := func(readStartMS, readEndMS int64, readLimit int, readWithUnFinish,
		reverse bool,
	) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
		part := req
		part.StartMS, part.EndMS, part.Limit, part.WithUnfinished = readStartMS, readEndMS, readLimit, readWithUnFinish
		rows, readErr := q.readStored(ctx, part, reverse)
		return nil, rows, readErr
	}
	_, rows, err := readHistoricalCoverageSeriesWithOptions(coverage, exs, req.TimeFrame, req.StartMS, req.EndMS, req.Limit,
		req.WithUnfinished, read, coverageQueryOptionsFromKline(options), q.Exchange)
	return rows, err
}

// readStored reads the raw (pre-coverage-adjustment) series. An aggregated timeframe is resampled from its
// stored sub-timeframe, which needs the full OHLCV columns even when the caller projects only some of them.
func (q Store) readStored(ctx context.Context, req ReadRequest, revRead bool) ([]*orm.DataSeries, *errs.Error) {
	fam := req.Ins.BarFamily()
	requested := fam.ResolveFields(req.Fields)
	queryFields, widened := aggregationQueryFields(fam, req.TimeFrame, req.Fields)
	req.Fields = queryFields
	rows, err := q.readStoredCore(ctx, req, revRead)
	if err == nil && widened {
		projectSeriesFields(rows, requested)
	}
	return rows, err
}

// storedReadPlan is the resolved window of one stored read: the bounds of the table read, what the coverage
// policy allows and how the result is completed. It needs no database access.
type storedReadPlan struct {
	fields  []string
	tfMSecs int64
	cal     *calendar.Calendar
	// startMs/finishEndMS bound the table read (narrowed to the physical coverage when that is bounded).
	startMs, finishEndMS int64
	// endMs is the end of the window after default resolution, maxEndMs the end the caller asked for.
	endMs, maxEndMs int64
	// unFinishMS is the bar the clock is in when the unfinished bar was asked for.
	unFinishMS int64
	// boundedReverse says a reverse read has a lower bound (a start was given or the physical coverage bounds it).
	boundedReverse   bool
	listingPrefix    historicalListingPrefix
	hasListingPrefix bool
	// empty: the physical coverage leaves nothing to read.
	empty bool
}

// planStoredRead resolves the window of a stored read of req: default bounds, the unfinished bar, the historical
// coverage policy and the listing prefix proof. It does not read the database.
func (q Store) planStoredRead(req ReadRequest, revRead bool) (*storedReadPlan, *errs.Error) {
	exs, timeframe, startMs, endMs, limit, withUnFinish := req.Ins, req.TimeFrame, req.StartMS, req.EndMS, req.Limit, req.WithUnfinished
	plan := &storedReadPlan{fields: exs.BarFamily().ResolveFields(req.Fields)}
	plan.tfMSecs = int64(utils2.TFToSecs(timeframe) * 1000)
	tfMSecs := plan.tfMSecs
	plan.boundedReverse = revRead && startMs > 0
	options := q.KlineRuntimeOptions()
	plan.cal = catalog.On(q.Queries).CalendarOf(exs)
	cal := plan.cal
	startMs, endMs = ParseDownArgsCal(cal, tfMSecs, startMs, endMs, limit, withUnFinish, options.Now())
	plan.endMs, plan.maxEndMs = endMs, endMs
	finishEndMS := cal.Bind(tfMSecs).Align(endMs)
	if withUnFinish {
		curMs := options.Now()
		plan.unFinishMS = cal.Bind(tfMSecs).Align(curMs)
		if finishEndMS > plan.unFinishMS {
			finishEndMS = plan.unFinishMS
		}
	}
	coverage := HistoricalCoverageForQueryWithOptions(exs.Symbol, options)
	coverageOptions := coverageQueryOptionsFromKline(options)
	consumerIntervals := historicalCoverageIntervalsWithOptions(coverage, exs.Symbol, timeframe, startMs, finishEndMS, coverageOptions)
	plan.listingPrefix, plan.hasListingPrefix = legacyListingPrefixProofWithOptions(
		coverage, exs, timeframe, startMs, consumerIntervals, coverageOptions, q.Exchange)
	physicalStart, physicalStop, physicalBound, coverageErr := historicalPhysicalCoverageBoundsWithListingPrefixWithOptions(
		coverage, exs.Symbol, timeframe, startMs, finishEndMS, plan.hasListingPrefix, coverageOptions)
	if coverageErr != nil {
		return nil, coverageErr
	}
	if physicalBound {
		if physicalStop <= physicalStart {
			plan.empty = true
			return plan, nil
		}
		startMs, finishEndMS = physicalStart, physicalStop
		plan.boundedReverse = true
	}
	plan.startMs, plan.finishEndMS = startMs, finishEndMS
	return plan, nil
}

// restoreListingPrefix prepends the 1m rows of the listing bucket that precede the stored bars, when the plan
// proved them and rows starts the bucket. subTF is the stored sub-timeframe rows were read from ("" if none).
func (q Store) restoreListingPrefix(ctx context.Context, plan *storedReadPlan, req ReadRequest, rows []*orm.DataSeries, subTF string) ([]*orm.DataSeries, *errs.Error) {
	exs, timeframe := req.Ins, req.TimeFrame
	prefix := plan.listingPrefix
	if !plan.hasListingPrefix || prefix.minuteStartMS >= prefix.storageStartMS ||
		!shouldRestoreHistoricalListingPrefix(timeframe, subTF, prefix, rows) {
		return rows, nil
	}
	queryStorageTF := subTF
	if queryStorageTF == "" {
		queryStorageTF = timeframe
	}
	if queryStorageTF != prefix.storageTF {
		return nil, errs.NewMsg(core.ErrBadConfig,
			"historical listing prefix storage mismatch for %s %s: query=%s proof=%s",
			exs.Symbol, timeframe, queryStorageTF, prefix.storageTF)
	}
	minuteRows, minuteSubTF, listingErr := q.querySeriesRows(ctx, exs, "1m", plan.fields,
		prefix.minuteStartMS, prefix.storageStartMS, 0, false, true)
	if listingErr != nil {
		return nil, listingErr
	}
	if minuteSubTF != "" {
		return nil, errs.NewMsg(core.ErrBadConfig,
			"historical listing prefix for %s resolved 1m through %s", exs.Symbol, minuteSubTF)
	}
	return prependHistoricalListingPrefix(exs, prefix, minuteRows, rows, q.Exchange)
}

// resampleStoredRows builds the requested timeframe from rows read from its stored sub-timeframe subTF and drops
// the last bar when it is not complete. Rows of a stored timeframe (subTF "") pass through.
func resampleStoredRows(exs *orm.Instrument, timeframe, subTF string, rows []*orm.DataSeries, tfMSecs int64, cal *calendar.Calendar) ([]*orm.DataSeries, *errs.Error) {
	if subTF == "" || len(rows) == 0 {
		return rows, nil
	}
	fromTFMS := int64(utils2.TFToSecs(subTF) * 1000)
	rows, lastFinish, err := orm.ResampleDataSeries(exs, timeframe, rows, nil, tfMSecs, 0, fromTFMS, cal, false)
	if err != nil {
		return nil, errs.New(core.ErrInvalidBars, err)
	}
	if !lastFinish && len(rows) > 0 {
		rows = rows[:len(rows)-1]
	}
	return rows, nil
}

// limitSeriesRows keeps the newest limit rows of a reverse read and the oldest limit rows of a forward one.
func limitSeriesRows(rows []*orm.DataSeries, limit int, revRead bool) []*orm.DataSeries {
	if len(rows) > limit && limit > 0 {
		if revRead {
			return rows[len(rows)-limit:]
		}
		return rows[:limit]
	}
	return rows
}

func (q Store) readStoredCore(ctx context.Context, req ReadRequest, revRead bool) ([]*orm.DataSeries, *errs.Error) {
	plan, planErr := q.planStoredRead(req, revRead)
	if planErr != nil {
		return nil, planErr
	}
	if plan.empty {
		return nil, nil
	}
	exs, timeframe := req.Ins, req.TimeFrame
	rows, subTF, err := q.querySeriesRows(ctx, exs, timeframe, plan.fields, plan.startMs, plan.finishEndMS, req.Limit,
		revRead, plan.boundedReverse)
	if err != nil {
		return nil, err
	}
	if revRead {
		slices.Reverse(rows)
	}
	if rows, err = q.restoreListingPrefix(ctx, plan, req, rows, subTF); err != nil {
		return nil, err
	}
	if rows, err = resampleStoredRows(exs, timeframe, subTF, rows, plan.tfMSecs, plan.cal); err != nil {
		return nil, err
	}
	rows = limitSeriesRows(rows, req.Limit, revRead)
	if len(rows) == 0 && plan.maxEndMs-plan.endMs > plan.tfMSecs {
		next := req
		next.Fields, next.StartMS, next.EndMS = plan.fields, plan.endMs, plan.maxEndMs
		return q.readStored(ctx, next, revRead)
	} else if req.WithUnfinished && len(rows) > 0 && plan.cal.Bind(plan.tfMSecs).Next(rows[len(rows)-1].TimeMS) == plan.unFinishMS {
		unbar, _, _ := getUnFinish(ctx, q.Queries, exs.ID, timeframe, plan.unFinishMS, plan.cal.Bind(plan.tfMSecs).BarEnd(plan.unFinishMS), "query")
		if unbar != nil {
			rows = append(rows, orm.NewDataSeriesFromKline(exs, timeframe, unbar, nil, false, false, plan.cal))
		}
	}
	return rows, nil
}

func shouldRestoreHistoricalListingPrefix(timeframe, subTF string, prefix historicalListingPrefix,
	rows []*orm.DataSeries,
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

func (q Store) QuerySeriesBatch(ctx context.Context, exsMap map[int32]*orm.Instrument, timeframe string, startMs, endMs int64, limit int, handle func(int32, []*orm.DataSeries)) *errs.Error {
	return q.QuerySeriesBatchFields(ctx, exsMap, timeframe, nil, startMs, endMs, limit, handle)
}

func (q Store) QuerySeriesBatchFields(ctx context.Context, exsMap map[int32]*orm.Instrument, timeframe string, fields []string, startMs, endMs int64, limit int, handle func(int32, []*orm.DataSeries)) *errs.Error {
	if len(exsMap) == 0 {
		return nil
	}
	options, optionsErr := q.RequireExplicitKlineRuntime()
	if optionsErr != nil {
		return optionsErr
	}
	if options.StrictHistoricalReplay() {
		sids := make([]int, 0, len(exsMap))
		for sid := range exsMap {
			sids = append(sids, int(sid))
		}
		sort.Ints(sids)
		for _, value := range sids {
			sid := int32(value)
			exs := exsMap[sid]
			rows, err := q.Read(ctx, ReadRequest{Ins: exs, TimeFrame: timeframe, Fields: fields,
				StartMS: startMs, EndMS: endMs, Limit: limit})
			if err != nil {
				return err
			}
			handle(sid, rows)
		}
		return nil
	}
	return q.querySeriesBatchFieldsRaw(ctx, exsMap, timeframe, fields, startMs, endMs, limit, handle)
}

// querySeriesBatchFieldsRaw reads the batch family by family (one query per family table) and hands the
// instruments over in ascending sid order.
func (q Store) querySeriesBatchFieldsRaw(ctx context.Context, exsMap map[int32]*orm.Instrument, timeframe string, fields []string, startMs, endMs int64, limit int, handle func(int32, []*orm.DataSeries)) *errs.Error {
	groups := make(map[*orm.BarFamily]map[int32]*orm.Instrument)
	for sid, exs := range exsMap {
		fam := exs.BarFamily()
		if groups[fam] == nil {
			groups[fam] = make(map[int32]*orm.Instrument)
		}
		groups[fam][sid] = exs
	}
	if len(groups) == 1 {
		for fam := range groups {
			return q.querySeriesBatchFamily(ctx, fam, exsMap, timeframe, fields, startMs, endMs, limit, handle)
		}
	}
	collected := make(map[int32][]*orm.DataSeries, len(exsMap))
	for _, fam := range orm.BarFamilyList {
		group := groups[fam]
		if len(group) == 0 {
			continue
		}
		if err := q.querySeriesBatchFamily(ctx, fam, group, timeframe, fields, startMs, endMs, limit, func(sid int32, rows []*orm.DataSeries) {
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

func (q Store) querySeriesBatchFamily(ctx context.Context, fam *orm.BarFamily, exsMap map[int32]*orm.Instrument, timeframe string, fields []string, startMs, endMs int64, limit int, handle func(int32, []*orm.DataSeries)) *errs.Error {
	requested := fam.ResolveFields(fields)
	fields, widened := aggregationQueryFields(fam, timeframe, fields)
	if widened {
		inner := handle
		handle = func(sid int32, rows []*orm.DataSeries) {
			projectSeriesFields(rows, requested)
			inner(sid, rows)
		}
	}
	tfMSecs := int64(utils2.TFToSecs(timeframe) * 1000)
	options := q.KlineRuntimeOptions()
	startMs, endMs = ParseDownArgsAt(tfMSecs, startMs, endMs, limit, false, options.Now())
	// One time window serves every instrument of the batch: it is bounded on the epoch grid, which is never
	// earlier than a session bar's own bound, and each instrument drops its unfinished bar after resampling.
	finishEndMS := calendar.FullDay.Bind(tfMSecs).Align(endMs)
	if options.Live {
		curMs := options.Now()
		unFinishMS := calendar.FullDay.Bind(tfMSecs).Align(curMs)
		if finishEndMS > unFinishMS {
			finishEndMS = unFinishMS
		}
	}
	return q.SeriesBackend().QuerySeriesBatch(ctx, q.Queries, fam, exsMap, timeframe, fields, startMs, finishEndMS, tfMSecs, handle)
}

func (q Store) querySeriesBatchQuest(ctx context.Context, fam *orm.BarFamily, exsMap map[int32]*orm.Instrument, timeframe string, fields []string, startMs, finishEndMS, tfMSecs int64, handle func(int32, []*orm.DataSeries)) *errs.Error {
	sidTA := make([]string, 0, len(exsMap))
	for _, exs := range exsMap {
		sidTA = append(sidTA, fmt.Sprintf("%v", exs.ID))
	}
	sidText := strings.Join(sidTA, ", ")
	sql := fmt.Sprintf(`
select cast(ts as long)/1000,%s from $tbl
where ts >= cast(%v as timestamp) and ts < cast(%v as timestamp) and sid in (%v)
order by sid,ts`, klineSelectProjection(fields, true), startMs*1000, finishEndMS*1000, sidText)
	subTF, pgRows, err_ := queryHyper(ctx, q.Queries, fam, timeframe, sql, 0)
	return handleSeriesBatchFieldsWithQuery(q.Queries, fam, exsMap, timeframe, fields, tfMSecs, subTF, pgRows, err_, handle)
}

func (q Store) UpdateSeries(ctx context.Context, exs *orm.Instrument, timeFrame string, startMS, endMS int64, rows []*orm.DataSeries, aggBig bool, skipHoles ...bool) *errs.Error {
	if _, err := q.RequireKlineRuntimeOptions(); err != nil {
		return err
	}
	if _, err := normalizeOHLCVSeries(rows, exs.ID); err != nil {
		return err
	}
	return q.UpdateKRange(ctx, exs, timeFrame, startMS, endMS, aggBig, skipHoles...)
}

func (q Store) GetSeries(ctx context.Context, exs *orm.Instrument, timeFrame string, startMS, endMS int64, limit int, withUnFinish bool) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	return q.GetSeriesFields(ctx, exs, timeFrame, nil, startMS, endMS, limit, withUnFinish)
}

// GetPhysicalSeriesFields is used by the feeder's internal canonical physical
// timeframe loader. It accepts only the immutable PhysicalBars proof for the
// requested storage timeframe; ordinary strategy reads remain Bars-gated.
func (q Store) GetPhysicalSeriesFields(ctx context.Context, exs *orm.Instrument, timeFrame string, fields []string,
	startMS, endMS int64, limit int, withUnFinish bool,
) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	return q.GetPhysicalSeriesFieldsForConsumer(ctx, exs, timeFrame, fields, timeFrame,
		startMS, endMS, limit, withUnFinish)
}

// GetPhysicalSeriesFieldsForConsumer permits an internal physical loader to
// use the extension tail only when its logical consumer is covered too.
func (q Store) GetPhysicalSeriesFieldsForConsumer(ctx context.Context, exs *orm.Instrument, timeFrame string, fields []string,
	consumerTimeframe string, startMS, endMS int64, limit int, withUnFinish bool,
) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	options, optionsErr := q.RequireExplicitKlineRuntime()
	if optionsErr != nil {
		return nil, nil, optionsErr
	}
	coverage := HistoricalCoverageForQueryWithOptions(exs.Symbol, options)
	if coverage == nil {
		return q.getSeriesFieldsRaw(ctx, exs, timeFrame, fields, startMS, endMS, limit, withUnFinish)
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
		intervals = extendLegacyListingCoverageWithOptions(coverage, exs, consumerTimeframe, startMS, intervals, coverageOptions, q.Exchange)
	}
	return readHistoricalCoverageIntervals(coverage, exs, timeFrame, startMS, endMS, limit, withUnFinish,
		intervals, func(readStartMS, readEndMS int64, readLimit int, readWithUnFinish, reverse bool) (
			[]*orm.AdjInfo, []*orm.DataSeries, *errs.Error,
		) {
			return q.getSeriesFieldsRawMode(ctx, exs, timeFrame, fields, readStartMS, readEndMS,
				readLimit, readWithUnFinish, reverse)
		})
}

func (q Store) GetSeriesFields(ctx context.Context, exs *orm.Instrument, timeFrame string, fields []string, startMS, endMS int64, limit int, withUnFinish bool) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	options, optionsErr := q.RequireExplicitKlineRuntime()
	if optionsErr != nil {
		return nil, nil, optionsErr
	}
	coverage := HistoricalCoverageForQueryWithOptions(exs.Symbol, options)
	if err := validateHistoricalCoverageFields(coverage, fields, exs.BarFamily()); err != nil {
		return nil, nil, err
	}
	if coverage == nil {
		return q.getSeriesFieldsRaw(ctx, exs, timeFrame, fields, startMS, endMS, limit, withUnFinish)
	}
	read := func(startMS, endMS int64, limit int, withUnFinish, reverse bool) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
		return q.getSeriesFieldsRawMode(ctx, exs, timeFrame, fields, startMS, endMS, limit, withUnFinish, reverse)
	}
	return readHistoricalCoverageSeriesWithOptions(coverage, exs, timeFrame, startMS, endMS, limit, withUnFinish,
		read, coverageQueryOptionsFromKline(options), q.Exchange)
}

func (q Store) getSeriesFieldsRaw(ctx context.Context, exs *orm.Instrument, timeFrame string, fields []string, startMS, endMS int64, limit int, withUnFinish bool) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	return q.getSeriesFieldsRawMode(ctx, exs, timeFrame, fields, startMS, endMS, limit, withUnFinish,
		startMS == 0 && limit > 0)
}

// getSeriesFieldsRawMode reads raw rows and the adjustment segments of the instrument (GetAdjs). Rows are never
// adjusted here: callers apply the mode they need (FactorLine.Adjust, ApplyAdj).
//
// A continuous series (Instrument.Combined, or a line that names contracts) has no rows of its own: it is read
// segment by segment from the contract of each segment, and every row carries its segment in Adj. Any other
// instrument is read from its own table, with the segments of its line when it has factors. A query without a
// catalog consults the factors of continuous series only, because it has no cache to make the lookup free.
func (q Store) getSeriesFieldsRawMode(ctx context.Context, exs *orm.Instrument, timeFrame string, fields []string,
	startMS, endMS int64, limit int, withUnFinish, reverse bool,
) ([]*orm.AdjInfo, []*orm.DataSeries, *errs.Error) {
	var line *orm.FactorLine
	// Combined is populated from banexg.Market.Combined at the symbol boundary.
	if exs.Combined || (q.Queries != nil && q.SymbolSrc != nil) {
		var err *errs.Error
		if line, err = adjust.On(q.Queries).GetFactorLine(ctx, exs.ID); err != nil {
			return nil, nil, err
		}
	}
	if line.Empty() && !exs.Combined {
		rows, err := q.readStored(ctx, ReadRequest{Ins: exs, TimeFrame: timeFrame, Fields: fields, StartMS: startMS, EndMS: endMS,
			Limit: limit, WithUnfinished: withUnFinish}, reverse)
		return nil, rows, err
	}
	nowMS := q.KlineRuntimeOptions().Now()
	adjs := openEndedSegments(line.Segments(core.AdjFront, nowMS, nowMS))
	if !exs.Combined && !line.Continuous() {
		rows, err := q.readStored(ctx, ReadRequest{Ins: exs, TimeFrame: timeFrame, Fields: fields, StartMS: startMS, EndMS: endMS,
			Limit: limit, WithUnfinished: withUnFinish}, reverse)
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
	rows, err := q.GetAdjSeriesFieldsMode(ctx, adjs, timeFrame, fields, startMS, endMS, limit,
		withUnFinish, reverse, q.readStored)
	if err != nil {
		return nil, nil, err
	}
	return adjs, BindSeriesTarget(rows, exs), nil
}

// openEndedSegments lets the last segment of a read run on. Segments ends the line at the runtime clock, but the
// clock only bounds what exists in a live run: a back-test reads ahead of its simulated clock (a page of bars
// up to the end of the range), so a clock-bounded last segment would hide the bars of the contract a roll point
// switches to until the clock has passed the point, which the bars of that contract themselves have to advance.
// The caller's end bound (getAdjSeriesFieldsMode) still limits every read.
func openEndedSegments(adjs []*orm.AdjInfo) []*orm.AdjInfo {
	if n := len(adjs); n > 0 {
		adjs[n-1].StopMS = math.MaxInt64
	}
	return adjs
}

func BindSeriesTarget(rows []*orm.DataSeries, exs *orm.Instrument) []*orm.DataSeries {
	if len(rows) == 0 || exs == nil {
		return rows
	}
	out := make([]*orm.DataSeries, 0, len(rows))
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

func (q Store) GetAdjSeries(ctx context.Context, adjs []*orm.AdjInfo, timeFrame string, startMS, endMS int64, limit int, withUnFinish bool) ([]*orm.DataSeries, *errs.Error) {
	return q.GetAdjSeriesFields(ctx, adjs, timeFrame, nil, startMS, endMS, limit, withUnFinish)
}

func (q Store) GetAdjSeriesFields(ctx context.Context, adjs []*orm.AdjInfo, timeFrame string, fields []string, startMS, endMS int64, limit int, withUnFinish bool) ([]*orm.DataSeries, *errs.Error) {
	if _, err := q.RequireExplicitKlineRuntime(); err != nil {
		return nil, err
	}
	return q.GetAdjSeriesFieldsMode(ctx, adjs, timeFrame, fields, startMS, endMS, limit, withUnFinish,
		startMS == 0 && limit > 0,
		func(ctx context.Context, req ReadRequest, reverse bool) ([]*orm.DataSeries, *errs.Error) {
			if reverse {
				req.StartMS = 0
			}
			return q.Read(ctx, req)
		})
}

// readFunc reads one segment of a stitched series; reverse says the newest rows of the window are wanted.
type readFunc func(ctx context.Context, req ReadRequest, reverse bool) ([]*orm.DataSeries, *errs.Error)

func (q Store) GetAdjSeriesFieldsMode(ctx context.Context, adjs []*orm.AdjInfo, timeFrame string, fields []string,
	startMS, endMS int64, limit int, withUnFinish, revRead bool, read readFunc,
) ([]*orm.DataSeries, *errs.Error) {
	if len(adjs) == 0 {
		return nil, nil
	}
	if endMS == 0 {
		endMS = q.KlineRuntimeOptions().Now()
	}
	var result []*orm.DataSeries
	if revRead {
		slices.Reverse(adjs)
		defer slices.Reverse(adjs)
	}
	for _, f := range adjs {
		// A segment without a contract (a point of an ordinary instrument) has no rows of another series.
		if f.Instrument == nil || f.StartMS >= endMS || f.StopMS <= startMS {
			continue
		}
		start := max(f.StartMS, startMS)
		stop := min(f.StopMS, endMS)
		rows, err := read(ctx, ReadRequest{Ins: f.Instrument, TimeFrame: timeFrame, Fields: fields, StartMS: start, EndMS: stop,
			Limit: limit, WithUnfinished: withUnFinish}, revRead)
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

func (q Store) querySeriesRows(ctx context.Context, exs *orm.Instrument, timeframe string, fields []string, startMs, finishEndMS int64,
	limit int, revRead, boundedReverse bool,
) ([]*orm.DataSeries, string, *errs.Error) {
	return q.SeriesBackend().QuerySeriesRows(ctx, q.Queries, exs, timeframe, fields, startMs, finishEndMS, limit, revRead, boundedReverse)
}

func (q Store) querySeriesRowsPg(ctx context.Context, exs *orm.Instrument, timeframe string, fields []string, startMs, finishEndMS int64,
	limit int, revRead, boundedReverse bool,
) ([]*orm.DataSeries, string, *errs.Error) {
	rows, subTF, err := q.querySeriesPg(ctx, exs, timeframe, fields, startMs, finishEndMS, limit,
		revRead, boundedReverse)
	if err != nil {
		return nil, "", storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return rows, subTF, nil
}

func (q Store) querySeriesRowsQuest(ctx context.Context, exs *orm.Instrument, timeframe string, fields []string, startMs, finishEndMS int64,
	limit int, revRead, boundedReverse bool,
) ([]*orm.DataSeries, string, *errs.Error) {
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
	subTF, pgRows, err_ := queryHyper(ctx, q.Queries, fam, timeframe, sql, limit)
	rows, err_ := MapToSeriesFieldsWithContext(ctx, exs, timeframe, fields, pgRows, err_)
	if err_ != nil {
		return nil, "", storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	return rows, subTF, nil
}

func (q Store) querySeriesPg(ctx context.Context, exs *orm.Instrument, timeframe string, fields []string, startMs, endMs int64,
	limit int, revRead, boundedReverse bool,
) ([]*orm.DataSeries, string, error) {
	tblName, subTF, rate := orm.ResolveBarTable(exs.BarFamily(), timeframe)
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
	pgRows, err := q.DB.Query(ctx, sql)
	rows, err := MapToSeriesFieldsWithContext(ctx, exs, timeframe, fields, pgRows, err)
	return rows, subTF, err
}

func QuoteSeriesFields(fields []string) []string {
	out := make([]string, 0, len(fields))
	for _, field := range fields {
		out = append(out, storage.QuoteIdent(field))
	}
	return out
}

// klineSelectProjection is the select list of a bar read for an already resolved field list (see
// BarFamily.ResolveFields).
func klineSelectProjection(fields []string, includeSID bool) string {
	cols := QuoteSeriesFields(fields)
	if includeSID {
		cols = append(cols, storage.QuoteIdent("sid"))
	}
	return strings.Join(cols, ",")
}

func (q Store) querySeriesBatchPg(ctx context.Context, fam *orm.BarFamily, exsMap map[int32]*orm.Instrument, timeframe string, fields []string, startMs, finishEndMS, tfMSecs int64, handle func(int32, []*orm.DataSeries)) *errs.Error {
	sidTA := make([]string, 0, len(exsMap))
	for _, exs := range exsMap {
		sidTA = append(sidTA, storage.Itoa(int64(exs.ID)))
	}
	tblName, subTF, _ := orm.ResolveBarTable(fam, timeframe)
	sidText := strings.Join(sidTA, ",")
	sql := fmt.Sprintf(`SELECT time,%s FROM %s
WHERE %s AND sid IN (%s)
ORDER BY sid, time`, klineSelectProjection(fields, true), tblName, buildPgTimeFilter(startMs, finishEndMS), sidText)
	pgRows, err_ := q.DB.Query(ctx, sql)
	return handleSeriesBatchFieldsWithQuery(q.Queries, fam, exsMap, timeframe, fields, tfMSecs, subTF, pgRows, err_, handle)
}

func handleSeriesBatch(exsMap map[int32]*orm.Instrument, timeframe string, tfMSecs int64, subTF string, pgRows pgx.Rows, err_ error, handle func(int32, []*orm.DataSeries)) *errs.Error {
	return handleSeriesBatchFields(exsMap, timeframe, orm.DefaultKlineFields(), tfMSecs, subTF, pgRows, err_, handle)
}

func handleSeriesBatchFields(exsMap map[int32]*orm.Instrument, timeframe string, fields []string, tfMSecs int64, subTF string, pgRows pgx.Rows, err_ error, handle func(int32, []*orm.DataSeries)) *errs.Error {
	return handleSeriesBatchFieldsWithQuery(nil, orm.BarFamilyFor("", ""), exsMap, timeframe, fields, tfMSecs, subTF, pgRows, err_, handle)
}

func handleSeriesBatchFieldsWithQuery(q *storage.Queries, fam *orm.BarFamily, exsMap map[int32]*orm.Instrument, timeframe string, fields []string, tfMSecs int64, subTF string, pgRows pgx.Rows, err_ error, handle func(int32, []*orm.DataSeries)) *errs.Error {
	if err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	defer pgRows.Close()
	if len(fields) == 0 {
		fields = fam.Names
	}
	// The rows read are bars of the stored sub-timeframe when the requested one is resampled.
	fromTFMS, readTFMS := int64(0), tfMSecs
	if subTF != "" {
		fromTFMS = int64(utils2.TFToSecs(subTF) * 1000)
		readTFMS = fromTFMS
	}
	grouped := make(map[int32][]*orm.DataSeries, len(exsMap))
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
			return storage.NewDbErr(core.ErrDbReadFail, err)
		}
		valueMap := make(map[string]any, len(fields))
		for i, field := range fields {
			valueMap[field] = values[i]
		}
		ins := exsMap[sid]
		grouped[sid] = append(grouped[sid], &orm.DataSeries{
			Source: orm.SeriesSourceKline, Sid: sid, TimeMS: timeMS, EndMS: catalog.On(q).CalendarOf(ins).Bind(readTFMS).BarEnd(timeMS),
			TimeFrame: timeframe, Closed: true, Values: valueMap, Ins: ins,
		})
	}
	if err := pgRows.Err(); err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	var seriesArr []*orm.DataSeries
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
			seriesArr, lastDone, err = orm.ResampleDataSeries(exs, timeframe, seriesArr, nil, tfMSecs, 0, fromTFMS, catalog.On(q).CalendarOf(exs), false)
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

func MapToSeriesFieldsWithContext(ctx context.Context, exs *orm.Instrument, timeframe string, fields []string, pgRows pgx.Rows, err_ error) ([]*orm.DataSeries, error) {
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
		fields = exs.BarFamily().Names
	}
	var out []*orm.DataSeries
	byteCounter := orm.SeriesByteCounter{Limit: orm.SeriesReadByteLimit(ctx)}
	var timeMS int64
	values := make([]any, len(fields))
	targets := make([]any, 1+len(fields))
	targets[0] = &timeMS
	for i := range values {
		targets[i+1] = &values[i]
	}
	dec := orm.NewRawDecoder(pgRows, len(fields))
	var rowBlock []orm.DataSeries
	for pgRows.Next() {
		timeMS = 0
		clear(values)
		decoded := false
		if dec != nil {
			timeMS, decoded = dec.Decode(pgRows, values)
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
			rowBlock = make([]orm.DataSeries, 256)
		}
		row := &rowBlock[0]
		rowBlock = rowBlock[1:]
		endMS := timeMS + tfMSecs
		if !full {
			endMS = cal.Bind(tfMSecs).BarEnd(timeMS)
		}
		*row = orm.DataSeries{
			Source: orm.SeriesSourceKline, Sid: sid, TimeMS: timeMS, EndMS: endMS,
			TimeFrame: timeframe, Closed: true, Values: valueMap, Ins: exs,
		}
		if err := byteCounter.AddSeries(row); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	return out, pgRows.Err()
}

// InsertRequest is one write of series rows into the bar table of their instrument.
type InsertRequest struct {
	TimeFrame string
	// Ins is the instrument the rows belong to. With it the write is registered: the written range is recorded
	// in sranges (holes are searched, AggBig refreshes the larger timeframes) under an insert marker that
	// survives a crash. Without it only the rows are written and the caller owns the bookkeeping.
	Ins *orm.Instrument
	// Sid identifies the instrument of an unregistered write (Ins == nil).
	Sid  int32
	Rows []*orm.DataSeries
	// AggBig updates the larger timeframes after a registered write.
	AggBig bool
}

// Insert writes req.Rows and returns how many rows were written. A caller-owned transaction is kept: the write
// runs inside it (a savepoint on PG) and never commits it.
func (q Store) Insert(ctx context.Context, req InsertRequest) (int64, *errs.Error) {
	if err := ctx.Err(); err != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, err)
	}
	if len(req.Rows) == 0 {
		return 0, nil
	}
	if _, err := q.RequireKlineRuntimeOptions(); err != nil {
		return 0, err
	}
	if req.Ins == nil {
		return q.insertPlain(ctx, req)
	}
	return q.insertRegistered(ctx, req)
}

// insertPlain writes rows of sid under the read lock of the table.
func (q Store) insertPlain(ctx context.Context, req InsertRequest) (int64, *errs.Error) {
	values, err := normalizeOHLCVSeries(req.Rows, req.Sid)
	if err != nil || len(values) == 0 {
		return 0, err
	}
	fam := q.BarFamilyOf(req.Sid)
	unlock, lockErr := q.TableReadLock(ctx, fam.Table(req.TimeFrame))
	if lockErr != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return q.insertOHLCVRowsLocked(ctx, fam, req.TimeFrame, values)
}

// insertRegistered writes the rows of an instrument and records the written range.
func (q Store) insertRegistered(ctx context.Context, req InsertRequest) (int64, *errs.Error) {
	exs, timeFrame := req.Ins, req.TimeFrame
	values, err := normalizeOHLCVSeries(req.Rows, exs.ID)
	if err != nil || len(values) == 0 {
		return 0, err
	}
	tblName := exs.BarTable(timeFrame)
	unlock, lockErr := q.TableReadLock(ctx, tblName)
	if lockErr != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	startMS := values[0].TimeMS
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	lastMS := values[len(values)-1].TimeMS
	// The written range ends at the label of the next bar, so that consecutive writes of a session market
	// (across a break, a night or a weekend) record one contiguous range.
	endMS := catalog.On(q.Queries).CalendarOf(exs).Bind(tfMSecs).Next(lastMS)
	insTs, addErr := q.AddInsKline(ctx, AddInsKlineParams{
		Sid:       exs.ID,
		Timeframe: timeFrame,
		StartMs:   startMS,
		StopMs:    endMS,
	})
	if addErr != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, addErr)
	}
	if insTs.IsZero() {
		return 0, nil
	}
	unit, txErr := q.SeriesBackend().BeginInsert(ctx, q.Queries)
	if txErr != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, txErr)
	}
	defer unit.Rollback(ctx)
	write := unit.Write
	num, err := On(write).insertOHLCVRowsLocked(ctx, exs.BarFamily(), timeFrame, values)
	if err != nil {
		return num, err
	}
	if err = On(write).finalizeKlineInsert(ctx, exs, timeFrame, startMS, endMS, lastMS, insTs, req.AggBig); err != nil {
		return num, err
	}
	if err_ := unit.Commit(ctx); err_ != nil {
		return num, storage.NewDbErr(core.ErrDbExecFail, err_)
	}
	return num, nil
}

// insertOHLCVRows writes rows of one instrument family into its table of timeFrame.
func (q Store) insertOHLCVRows(ctx context.Context, fam *orm.BarFamily, timeFrame string, rows []*orm.DataSeries) (int64, *errs.Error) {
	return q.SeriesBackend().InsertRows(ctx, q.Queries, fam, timeFrame, rows)
}

// insertOHLCVRowsLeased writes rows under the shared lease of the target table, which keeps a table swap from
// replacing it in the middle of the write.
func (q Store) insertOHLCVRowsLeased(ctx context.Context, fam *orm.BarFamily, timeFrame string, rows []*orm.DataSeries) (int64, *errs.Error) {
	unlock, lockErr := q.TableReadLock(ctx, fam.Table(timeFrame))
	if lockErr != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return q.insertOHLCVRowsLocked(ctx, fam, timeFrame, rows)
}

// insertOHLCVRowsLocked writes rows while the caller holds the target table read lock.
func (q Store) insertOHLCVRowsLocked(ctx context.Context, fam *orm.BarFamily, timeFrame string, rows []*orm.DataSeries) (int64, *errs.Error) {
	return q.SeriesBackend().InsertRowsLocked(ctx, q.Queries, fam, timeFrame, rows)
}

func (q Store) insertOHLCVRowsLockedQuest(ctx context.Context, fam *orm.BarFamily, timeFrame string, rows []*orm.DataSeries) (int64, *errs.Error) {
	req := klineBulkInsert(fam, timeFrame, rows, true)
	n, err := q.Backend().BulkInsert(ctx, q.Queries, req)
	if err != nil {
		return n, storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return n, nil
}

// SubQueries exposes the pgx.Tx method set even when its underlying handle
// is a pool connection. Inspect that handle before deciding SAVEPOINT is valid.
func isOHLCVTransaction(db storage.DBTX) bool {
	for {
		if sub, ok := db.(*storage.SubQueries); ok {
			db = sub.Db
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

// Cleanup must survive caller cancellation without waiting indefinitely.
func rollbackOHLCVTransaction(ctx context.Context, tx pgx.Tx) {
	cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_ = tx.Rollback(cleanup)
}

func (q Store) insertOHLCVSeriesPgContext(ctx context.Context, fam *orm.BarFamily, timeFrame string, rows []*orm.DataSeries) (int64, *errs.Error) {
	if !isOHLCVTransaction(q.DB) {
		beginner, ok := q.DB.(storage.DbBeginner)
		if !ok {
			return 0, storage.NewDbErr(core.ErrDbExecFail, fmt.Errorf("database connection does not support transactions"))
		}
		tx, beginErr := beginner.Begin(ctx)
		if beginErr != nil {
			return 0, storage.NewDbErr(core.ErrDbExecFail, beginErr)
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
			return n, storage.NewDbErr(core.ErrDbExecFail, err)
		}
		if commitErr := tx.Commit(ctx); commitErr != nil {
			return n, storage.NewDbErr(core.ErrDbExecFail, commitErr)
		}
		committed = true
		return n, nil
	}
	return insertOHLCVSeriesPgTxContext(ctx, q.DB, fam, timeFrame, rows)
}

func insertOHLCVSeriesPgTxContext(ctx context.Context, db storage.DBTX, fam *orm.BarFamily, timeFrame string, rows []*orm.DataSeries) (int64, *errs.Error) {
	req := klineBulkInsert(fam, timeFrame, rows, false)
	tblName := req.Table
	const savepoint = "banbot_kline_copy"
	if _, err := db.Exec(ctx, "SAVEPOINT "+savepoint); err != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, err)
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
	n, err := storage.PgCopyRows(ctx, db, req)
	if err != nil {
		if canceled := ctx.Err(); canceled != nil {
			return 0, storage.NewDbErr(core.ErrDbExecFail, canceled)
		}
		if _, rollbackErr := db.Exec(ctx, "ROLLBACK TO SAVEPOINT "+savepoint); rollbackErr != nil {
			return 0, storage.NewDbErr(core.ErrDbExecFail, rollbackErr)
		}
		tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
		startMS := rows[0].TimeMS
		endMS := rows[len(rows)-1].TimeMS + tfMSecs
		sql := fmt.Sprintf("DELETE FROM %s WHERE sid = $1 AND time >= $2 AND time < $3", tblName)
		if _, delErr := db.Exec(ctx, sql, rows[0].Sid, startMS, endMS); delErr != nil {
			return 0, storage.NewDbErr(core.ErrDbExecFail, delErr)
		}
		n, err = storage.PgCopyRows(ctx, db, req)
		if err != nil {
			return 0, storage.NewDbErr(core.ErrDbExecFail, err)
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, err)
	}
	if _, releaseErr := db.Exec(ctx, "RELEASE SAVEPOINT "+savepoint); releaseErr != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, releaseErr)
	}
	success = true
	return n, nil
}

func ohlcvSeriesValues(row *orm.DataSeries, sid int32) (*orm.DataSeries, *errs.Error) {
	if row == nil {
		return nil, errs.NewMsg(core.ErrInvalidBars, "series row is nil")
	}
	if err := orm.ValidateOHLCVSeries(row); err != nil {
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

// klineExtraFields lists the extension columns carried by the rows: every key that is not a column of the
// family (see BarFamily.reserved), sorted.
func klineExtraFields(fam *orm.BarFamily, rows []*orm.DataSeries) []string {
	seen := make(map[string]bool)
	for _, row := range rows {
		for field := range row.Values {
			if !fam.Reserved(field) && strings.TrimSpace(field) != "" {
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

func questKlineExtraColumns(fam *orm.BarFamily, columns []qdbx.Column) []qdbx.Column {
	result := make([]qdbx.Column, 0, len(columns))
	for _, column := range columns {
		if strings.TrimSpace(column.Name) == "" || fam.Reserved(column.Name) {
			continue
		}
		result = append(result, column)
	}
	return result
}

func buildQuestKlineAddColumnSQL(table string, column qdbx.Column) (string, error) {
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
		storage.QuoteIdent(table), storage.QuoteIdent(column.Name), typeName), nil
}

// ensureQuestKlineExtraColumns adds to table the extension columns of columns (the schema of another table of
// the same family) it does not have yet.
func ensureQuestKlineExtraColumns(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, table string, columns []qdbx.Column) error {
	extraColumns := questKlineExtraColumns(fam, columns)
	if len(extraColumns) == 0 {
		return nil
	}
	existing, err := qdbx.QueryColumns(ctx, q.DB, table)
	if err != nil {
		return err
	}
	existingByName := make(map[string]qdbx.Column, len(existing))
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
		if _, err := q.DB.Exec(ctx, statement); err != nil && !storage.IsQuestDuplicateColumnErr(err) {
			return err
		}
		existingByName[column.Name] = column
	}
	return nil
}

func questKlineDataFields(columns []qdbx.Column) []string {
	return questKlineDataFieldsForTime(columns, "ts")
}

func questKlineDataFieldsForTime(columns []qdbx.Column, timeColumn string) []string {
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

func buildQuestKlineAggregateQuery(table string, columns []qdbx.Column) (string, []string, error) {
	timeColumn, _, err := qdbx.RewriteSchema(columns)
	if err != nil {
		return "", nil, err
	}
	if !qdbx.HasColumn(columns, "sid") {
		return "", nil, fmt.Errorf("questdb kline table %q has no sid column", table)
	}
	fields := questKlineDataFieldsForTime(columns, timeColumn)
	if len(fields) == 0 {
		return "", nil, fmt.Errorf("questdb kline table %q has no data columns", table)
	}
	selectCols := append([]string{fmt.Sprintf("cast(%s as long)/1000", storage.QuoteIdent(timeColumn))}, QuoteSeriesFields(fields)...)
	return fmt.Sprintf(`SELECT %s
FROM %s
WHERE %s = $1 AND %s >= $2 AND %s < $3
ORDER BY %s`, strings.Join(selectCols, ", "), storage.QuoteIdent(table), storage.QuoteIdent("sid"), storage.QuoteIdent(timeColumn), storage.QuoteIdent(timeColumn), storage.QuoteIdent(timeColumn)), fields, nil
}

func normalizeOHLCVSeries(rows []*orm.DataSeries, sid int32) ([]*orm.DataSeries, *errs.Error) {
	values := make([]*orm.DataSeries, 0, len(rows))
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

// seriesRowSource streams DataSeries rows as the values of a bar table write: sid, the time column, then the
// family and extension columns. Missing values are NULL (zero for ZeroFill columns, see BarFamily.writeValue).
type seriesRowSource struct {
	rows   []*orm.DataSeries
	fam    *orm.BarFamily
	fields []string // the family columns followed by the extension columns of the batch
	asTime bool     // the time column is a time.Time (QuestDB) instead of unix milliseconds (PG)
	idx    int
}

func (r *seriesRowSource) Next() bool {
	r.idx++
	return r.idx <= len(r.rows)
}

func (r *seriesRowSource) Fill(dst []any) {
	row := r.rows[r.idx-1]
	dst[0] = row.Sid
	if r.asTime {
		dst[1] = time.UnixMilli(row.TimeMS).UTC()
	} else {
		dst[1] = row.TimeMS
	}
	for i, field := range r.fields {
		dst[2+i] = r.fam.WriteValue(row.Values, field)
	}
}

func (r *seriesRowSource) Err() error { return nil }

// klineBulkInsert is the bulk write of rows into the table of fam at timeFrame. QuestDB tables deduplicate on
// (sid, ts), so rewriting rows is harmless and a failed ILP request may fall back to INSERT.
func klineBulkInsert(fam *orm.BarFamily, timeFrame string, rows []*orm.DataSeries, quest bool) *storage.BulkInsert {
	timeCol := "time"
	if quest {
		timeCol = "ts"
	}
	fields := klineExtraFields(fam, rows)
	cols := fam.InsertColumns(timeCol, fields)
	types := make([]storage.ColType, len(cols))
	types[0], types[1] = storage.ColInt32, storage.ColInt64
	if quest {
		types[1] = storage.ColTimestamp
	}
	for i, name := range cols[2:] {
		if def, ok := fam.Field(name); ok {
			if def.Type == "int" {
				types[2+i] = storage.ColInt64
			} else {
				types[2+i] = storage.ColFloat64
			}
		}
	}
	return &storage.BulkInsert{
		Table: fam.Table(timeFrame), Cols: cols, Types: types, TimeCol: 1, Idempotent: quest,
		Source: func() storage.RowSource {
			return &seriesRowSource{rows: rows, fam: fam, fields: cols[2:], asTime: quest}
		},
	}
}
