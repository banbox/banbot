package source

import (
	"context"
	"fmt"
	"math"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	ormSeries "github.com/banbox/banbot/orm/series"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
)

func ProjectSeriesInfo(info *orm.SeriesInfo, fields []string) (*orm.SeriesInfo, error) {
	cp := *info
	cp.Binding = info.Binding
	if len(fields) == 0 {
		cp.Binding.Fields = append([]orm.SeriesField(nil), info.Binding.Fields...)
		return &cp, nil
	}
	available := make(map[string]orm.SeriesField, len(info.Binding.Fields))
	for _, field := range info.Binding.Fields {
		available[field.Name] = field
	}
	cp.Binding.Fields = make([]orm.SeriesField, 0, len(fields))
	for _, name := range orm.NormalizeSeriesFields(info.Name, fields) {
		field, ok := available[name]
		if !ok {
			return nil, errs.NewMsg(core.ErrBadConfig, "unsupported field %q", name)
		}
		cp.Binding.Fields = append(cp.Binding.Fields, field)
	}
	return &cp, nil
}

// ReadSubscriptionPage retains arbitrary series repository projections.
// Kline pages require ReadRuntimePage so their exchange,
// adjustment and symbol ownership are explicit.
func (c *DataSourceCatalog) ReadSubscriptionPage(ctx context.Context, repo ormSeries.SeriesRepo, storage *ormStorage.Storage, sub orm.Subscription, start, end int64, limit int) ([]*orm.DataSeries, error) {
	if ctx == nil || c == nil || limit <= 0 {
		return nil, fmt.Errorf("storage page requires context, catalog and positive limit")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	items, err := c.NormalizeSubscriptions([]Subscription{sub})
	if err != nil {
		return nil, err
	}
	sub = items[0]
	if sub.Source == orm.SeriesSourceKline {
		return nil, fmt.Errorf("kline page requires explicit runtime dependencies")
	}
	if repo == nil {
		return nil, fmt.Errorf("series page requires explicit repository")
	}
	source := c.GetDataSource(sub.Source)
	srcInfo, tfErr := ResolveSourceSeriesInfo(source, sub.TimeFrame)
	if tfErr != nil {
		return nil, tfErr
	}
	info, err := ProjectSeriesInfo(srcInfo, sub.Fields)
	if err != nil {
		return nil, err
	}
	rows, readErr := ReadSeriesStoreOrResample(ctx, ormSeries.NewSeriesStore(repo), source, info, sub.Ins, start, end, limit)
	if readErr != nil {
		return nil, readErr
	}
	return rows, nil
}

func ReadSeriesStoreOrResample(ctx context.Context, store *ormSeries.SeriesStore, source DataSource, info *orm.SeriesInfo, target *orm.Instrument, startMS, endMS int64, limit int) ([]*orm.DataSeries, *errs.Error) {
	rows, err := store.Read(ctx, info, target, startMS, endMS, limit)
	if err != nil || len(rows) > 0 || source == nil {
		return rows, err
	}
	multi, okMulti := source.(TimeFrameSeriesSource)
	resampler, okRes := source.(SubTimeFrameResampleSource)
	if !okMulti || !okRes {
		return nil, nil
	}
	toTFSecs, tfErr := utils2.TFToSecSafe(info.TimeFrame)
	if tfErr != nil || toTFSecs <= 0 {
		return nil, nil
	}
	toTFMS := int64(toTFSecs) * 1000
	// Buckets follow the target's calendar: the epoch grid around the clock, sessions otherwise.
	cal := target.Calendar()
	alignedStart := cal.Bind(toTFMS).First(startMS)
	if alignedStart >= endMS {
		return nil, nil
	}
	var subEndMS int64
	if endMS == math.MaxInt64 {
		subEndMS = math.MaxInt64
	} else {
		// The label after the bucket that holds endMS-1 (or after the next one when endMS-1 is not traded).
		lastBucketStart := cal.Bind(toTFMS).Align(endMS - 1)
		if math.MaxInt64-toTFMS < lastBucketStart {
			subEndMS = math.MaxInt64
		} else {
			subEndMS = cal.Bind(toTFMS).Next(lastBucketStart)
		}
	}
	if limit > 0 && int64(limit) <= (math.MaxInt64-alignedStart)/toTFMS {
		if capEnd := cal.Bind(toTFMS).Ahead(alignedStart, limit); capEnd < subEndMS {
			subEndMS = capEnd
		}
	}
	// A daily or longer bucket can open before its label (night session): read its sub-rows from there.
	subStartMS := cal.Bind(toTFMS).Open(alignedStart)

	rawReadCtx := orm.WithSeriesReadByteLimit(ctx, 0)
	for _, subTF := range resampler.SubTimeFrames(info.TimeFrame) {
		subSecs, sErr := utils2.TFToSecSafe(subTF)
		if sErr != nil || subSecs <= 0 {
			continue
		}
		baseSubInfo, ok := multi.SeriesInfoForTimeFrame(subTF)
		if !ok || baseSubInfo == nil {
			continue
		}
		projSubInfo := *baseSubInfo
		projSubInfo.Binding = baseSubInfo.Binding
		projSubInfo.Binding.Fields = append([]orm.SeriesField(nil), info.Binding.Fields...)
		subLimit := 0
		if limit > 0 && cal.Full() {
			// On a session calendar the number of sub-rows per bucket varies: the time range bounds the read.
			ratio := int(toTFMS / (int64(subSecs) * 1000))
			if ratio > 0 && limit <= math.MaxInt/ratio {
				subLimit = limit * ratio
			}
		}
		subSeries, subErr := store.Read(rawReadCtx, &projSubInfo, target, subStartMS, subEndMS, subLimit)
		if subErr != nil || len(subSeries) == 0 {
			continue
		}
		closedSubRecs := filterClosedBucketSubRecords(subSeries, startMS, endMS, toTFMS, cal)
		if len(closedSubRecs) == 0 {
			continue
		}
		aggRecs, aggErr := orm.ResampleSeriesRecords(info, target, closedSubRecs, toTFMS, 0, cal)
		if aggErr != nil {
			return nil, errs.New(core.ErrDbReadFail, aggErr)
		}
		if limit > 0 && len(aggRecs) > limit {
			aggRecs = aggRecs[:limit]
		}
		out := orm.RecordsToSeries(info, target, aggRecs)
		if bErr := orm.CheckDataSeriesBytes(ctx, out); bErr != nil {
			return nil, errs.New(core.ErrDbReadFail, bErr)
		}
		return out, nil
	}
	return nil, nil
}

func filterClosedBucketSubRecords(subSeries []*orm.DataSeries, startMS, endMS, toTFMS int64, cal *calendar.Calendar) []*orm.DataRecord {
	var out []*orm.DataRecord
	var bucket []*orm.DataRecord
	var bucketTime int64
	flush := func() {
		if len(bucket) == 0 {
			return
		}
		if bucketTime >= startMS && bucketTime < endMS && bucket[len(bucket)-1].EndMS == cal.Bind(toTFMS).BarEnd(bucketTime) {
			out = append(out, bucket...)
		}
		bucket = nil
	}
	for _, item := range subSeries {
		rec := orm.SeriesToRecord(item)
		if rec == nil {
			continue
		}
		bt, _ := cal.Bind(toTFMS).Slot(0, rec.TimeMS)
		if len(bucket) > 0 && bt != bucketTime {
			flush()
		}
		if len(bucket) == 0 {
			bucketTime = bt
		}
		bucket = append(bucket, rec)
	}
	flush()
	return out
}

// ReadRuntimePage also retains the runtime's historical
// coverage, adjustment/symbol scope and exchange adapter on kline reads.
func (c *DataSourceCatalog) ReadRuntimePage(ctx context.Context, repo ormSeries.SeriesRepo, env Env, sub orm.Subscription, start, end int64, limit int) ([]*orm.DataSeries, error) {
	if env == nil {
		return nil, fmt.Errorf("runtime page dependencies are required")
	}
	if sub.Source != orm.SeriesSourceKline {
		return c.ReadSubscriptionPage(ctx, repo, env.Store(), sub, start, end, limit)
	}
	if ctx == nil || limit <= 0 {
		return nil, fmt.Errorf("storage page requires context and positive limit")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	items, err := c.NormalizeSubscriptions([]Subscription{sub})
	if err != nil {
		return nil, err
	}
	sub = items[0]
	if env.Store() == nil || !env.HasClock() {
		return nil, fmt.Errorf("runtime page requires explicit storage and clock")
	}
	// K-lines are read with the data venue of the instrument's market
	sess, conn, readErr := env.ReadSession(ctx, sub.Ins)
	if readErr != nil {
		return nil, readErr
	}
	defer conn.Release()
	rows, readErr := ormSeries.On(sess).Read(ctx, ormSeries.ReadRequest{Ins: sub.Ins, TimeFrame: sub.TimeFrame, Fields: orm.MergeSeriesFields(sub.Fields, sub.SeriesFields), StartMS: start, EndMS: end, Limit: limit, WithUnfinished: false})
	if readErr != nil {
		return nil, readErr
	}
	if err := orm.CheckDataSeriesBytes(ctx, rows); err != nil {
		return nil, err
	}
	return rows, nil
}
