package series

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	exgmarket "github.com/banbox/banbot/exg/market"
	exgvenue "github.com/banbox/banbot/exg/venue"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/market/calendar/ohlcv"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/cliui"
	"github.com/banbox/banbot/pkg/colls"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"

	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
)

// QueryOHLCV queries K-lines using the legacy banexg.Kline representation.
//
// Deprecated: use QuerySeries, which returns DataSeries values, instead.
func (q Store) QueryOHLCV(ctx context.Context, exs *orm.Instrument, timeframe string, startMs, endMs int64, limit int, withUnFinish bool) ([]*banexg.Kline, *errs.Error) {
	rows, err := q.Read(ctx, ReadRequest{Ins: exs, TimeFrame: timeframe, StartMS: startMs, EndMS: endMs, Limit: limit, WithUnfinished: withUnFinish})
	if err != nil {
		return nil, err
	}
	klines, projectErr := SeriesToKLines(rows, exs)
	if projectErr != nil {
		return nil, errs.New(core.ErrInvalidBars, projectErr)
	}
	return klines, nil
}

type KlineSid struct {
	banexg.Kline
	Sid int32
}

// KlineExchangeFactory creates an adapter for a stored exchange/market
// identity. The caller owns the adapters it returns.
type KlineExchangeFactory func(context.Context, string, string) (banexg.Venue, *errs.Error)

// KlineSyncDeps supplies the runtime-owned resources required to synchronize
// stored kline timeframes. Symbols must contain every stored identity that can
// be corrected; this operation is deliberately not limited to configured pairs.
type KlineSyncDeps struct {
	Context         context.Context
	Queries         *storage.Queries
	Symbols         []*orm.Instrument
	ExchangeFactory KlineExchangeFactory
	ConfirmAll      func(context.Context) (bool, error)
	Logger          *zap.Logger
	// Scoped marks Symbols as the instruments of ONE selected market: the synchronization (range repair
	// included) touches exactly those instruments, an empty list is a no-op instead of "everything".
	Scoped bool
}

// QueryOHLCVBatch queries K-lines in batches using the legacy banexg.Kline representation.
//
// Deprecated: use QuerySeriesBatch, which returns DataSeries values, instead.
func (q Store) QueryOHLCVBatch(ctx context.Context, exsMap map[int32]*orm.Instrument, timeframe string, startMs, endMs int64, limit int, handle func(int32, []*banexg.Kline)) *errs.Error {
	var projectErr *errs.Error
	err := q.QuerySeriesBatch(ctx, exsMap, timeframe, startMs, endMs, limit, func(sid int32, rows []*orm.DataSeries) {
		if projectErr != nil {
			return
		}
		klines, err := SeriesToKLines(rows, exsMap[sid])
		if err != nil {
			projectErr = errs.New(core.ErrInvalidBars, err)
			return
		}
		handle(sid, klines)
	})
	if err != nil {
		return err
	}
	return projectErr
}

func (q Store) GetKLineTimes(ctx context.Context, sid int32, timeframe string, startMs, endMs int64) ([]int64, *errs.Error) {
	return q.SeriesBackend().KLineTimes(ctx, q.Queries, sid, timeframe, startMs, endMs)
}

func (q Store) getKLineTimesQuest(ctx context.Context, sid int32, timeframe string, startMs, endMs int64) ([]int64, *errs.Error) {
	tblName := q.BarTable(sid, timeframe)
	dctSql := fmt.Sprintf(`
select cast(ts as long)/1000 from %s
where sid=%d and ts >= cast(%v as timestamp) and ts < cast(%v as timestamp)
order by ts`, tblName, sid, startMs*1000, endMs*1000)
	rows, err_ := q.DB.Query(ctx, dctSql)
	res, err_ := mapToItems(rows, err_, func() (*int64, []any) {
		var t int64
		return &t, []any{&t}
	})
	if err_ != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	resList := make([]int64, len(res))
	for i, v := range res {
		resList[i] = *v
	}
	return resList, nil
}

func (q Store) GetKLineTimeRange(ctx context.Context, sid int32, timeframe string) (int64, int64, *errs.Error) {
	return q.SeriesBackend().KLineTimeRange(ctx, q.Queries, sid, timeframe)
}

func (q Store) getKLineTimeRangeQuest(ctx context.Context, sid int32, timeframe string) (int64, int64, *errs.Error) {
	tblName := q.BarTable(sid, timeframe)
	sql := fmt.Sprintf("select min(cast(ts as long)/1000), max(cast(ts as long)/1000) from %s where sid=%d", tblName, sid)
	row := q.DB.QueryRow(ctx, sql)
	var minTime, maxTime *int64
	if err := row.Scan(&minTime, &maxTime); err != nil {
		return 0, 0, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	if minTime == nil || maxTime == nil {
		return 0, 0, nil
	}
	return *minTime, *maxTime, nil
}

// planBarGaps is the pure hole plan of UpdateKHoles for a window that holds bars: the gaps between the stored bar
// times barTimes (ascending, non-empty) and the window bounds, in calendar steps of tfMSecs. A trailing hole is
// only recorded when the last stored bar is at least five bars behind the last closed one at nowMS (the newest
// bars may not be published yet). unaligned lists the (previous, current) bar times that are closer than one step.
func planBarGaps(cal *calendar.Calendar, tfMSecs int64, barTimes []int64, startMS, endMS, nowMS int64) (holes []orm.MSRange, unaligned [][2]int64) {
	if barTimes[0] > startMS {
		holes = append(holes, orm.MSRange{Start: startMS, Stop: barTimes[0]})
	}
	prevTime := barTimes[0]
	for _, t := range barTimes[1:] {
		next := cal.Bind(tfMSecs).Next(prevTime)
		if t > next {
			holes = append(holes, orm.MSRange{Start: next, Stop: t})
		} else if t < next {
			unaligned = append(unaligned, [2]int64{prevTime, t})
		}
		prevTime = t
	}
	next := cal.Bind(tfMSecs).Next(prevTime)
	maxEnd := cal.Bind(tfMSecs).Prev(cal.Bind(tfMSecs).Align(nowMS))
	if cal.Bind(tfMSecs).Count(next, maxEnd) >= 5 && endMS > next {
		holes = append(holes, orm.MSRange{Start: next, Stop: min(endMS, maxEnd)})
	}
	return holes, unaligned
}

// dropTinyHoles removes the holes of at most minHole bars: a 1m gap that short is a venue artifact, not missing data.
func dropTinyHoles(cal *calendar.Calendar, tfMSecs int64, holes []orm.MSRange, minHole int) []orm.MSRange {
	hs := holes[:0]
	for _, h := range holes {
		if cal.Bind(tfMSecs).Count(h.Start, h.Stop) <= minHole {
			continue
		}
		hs = append(hs, h)
	}
	return hs
}

func (q Store) UpdateKHoles(ctx context.Context, sid int32, timeFrame string, startMS, endMS int64, isCont bool) *errs.Error {
	_ = isCont
	if startMS <= 0 || endMS <= startMS {
		return nil
	}
	options, optionsErr := q.RequireKlineRuntimeOptions()
	if optionsErr != nil {
		return optionsErr
	}
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	barTimes, err := q.GetKLineTimes(ctx, sid, timeFrame, startMS, endMS)
	if err != nil {
		return err
	}
	exs := q.SymbolByID(sid)
	// Bars are expected where the instrument's calendar has trading time (FullDay without a catalog entry).
	cal := ormCatalog.On(q.Queries).CalendarOf(exs)
	holes := make([]orm.MSRange, 0)
	if len(barTimes) == 0 {
		// **QuestDB WAL 延迟防护**：防止 WAL 延迟导致读取结果为空。
		// 若 `srangesCache` 已覆盖该区间，此处空值即为「假阴性」。
		// 严禁写入 `has_data=false`，否则其新时间戳会使 `LATEST BY` 永久覆盖旧的正确记录，导致回测时重复下载。
		if q.SeriesBackend().HoleDetectionCovered(q.Queries, exs, timeFrame, startMS, endMS) {
			// Fully covered by in-process has_data=true cache: skip hole detection.
			return nil
		}
		holes = append(holes, orm.MSRange{Start: startMS, Stop: endMS})
	} else {
		var unaligned [][2]int64
		holes, unaligned = planBarGaps(cal, tfMSecs, barTimes, startMS, endMS, options.Now())
		for _, pair := range unaligned {
			log.Warn("invalid timeframe or kline", zap.Int32("sid", sid), zap.String("tf", timeFrame),
				zap.Int64("intv", (pair[1]-pair[0])/1000), zap.Int64("tfmsecs", tfMSecs/1000), zap.Int64("time", pair[1]))
		}
	}
	// Keep only the parts where the calendar expects bars: breaks, nights, weekends and holidays are not holes.
	holes = orm.ExpectedHoles(cal, tfMSecs, holes)
	if len(holes) == 0 {
		// No holes found – mark the entire window as has_data=true in one atomic call.
		tbl := exs.BarTable(timeFrame)
		// Reuse q so PostgreSQL callers stay inside the InsertOHLCVSeriesAuto
		// transaction; acquiring a second connection here self-blocks on sranges.
		if err := q.UpdateSRangesWithHoles(ctx, sid, tbl, timeFrame, startMS, endMS, nil); err != nil {
			return storage.NewDbErr(core.ErrDbExecFail, err)
		}
		return nil
	}
	if exs == nil {
		log.Warn("no ExSymbol found", zap.Int32("sid", sid))
		return nil
	}
	exchange := q.Exchange
	if exchange == nil {
		return errs.NewMsg(core.ErrExgNotInit, "query requires an exchange adapter")
	}

	// Filter out tiny 1m holes.
	if tfMSecs == 60000 {
		holes = dropTinyHoles(cal, tfMSecs, holes, exchange.Info().Min1mHole)
	}
	if err := q.rewriteHoleRangesInWindow(ctx, sid, timeFrame, startMS, endMS, holes); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (q Store) rewriteHoleRangesInWindow(ctx context.Context, sid int32, timeFrame string, startMS, endMS int64, holes []orm.MSRange) error {
	tbl := q.BarTable(sid, timeFrame)
	// Use a single read+write cycle so QuestDB WAL commit lag between two consecutive
	// UpdateSRanges calls cannot lose the has_data=true regions.
	return q.UpdateSRangesWithHoles(ctx, sid, tbl, timeFrame, startMS, endMS, holes)
}

// exactKlineHoles is barHoles on the always-open calendar: every missing fixed step is a hole.
func exactKlineHoles(barTimes []int64, tfMSecs, startMS, endMS int64) []orm.MSRange {
	return orm.BarHoles(calendar.FullDay, barTimes, tfMSecs, startMS, endMS)
}

func (q Store) RepairKlineRangeFromPhysical(ctx context.Context, sid int32, timeframe string, startMS, endMS int64) *errs.Error {
	if startMS <= 0 || endMS <= startMS {
		return nil
	}
	tfMSecs := int64(utils2.TFToSecs(timeframe) * 1000)
	barTimes, err := q.GetKLineTimes(ctx, sid, timeframe, startMS, endMS)
	if err != nil {
		return err
	}
	if err := q.rewriteHoleRangesInWindow(ctx, sid, timeframe, startMS, endMS,
		orm.BarHoles(ormCatalog.On(q.Queries).CalendarOf(q.SymbolByID(sid)), barTimes, tfMSecs, startMS, endMS)); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// queryHyper runs a bar read on the table of fam that serves timeFrame ($tbl in sql): its own table for a
// stored timeframe, otherwise the table of the stored sub-timeframe it is aggregated from (returned as subTF).
func queryHyper(ctx context.Context, sess *storage.Queries, fam *orm.BarFamily, timeFrame, sql string, limit int, args ...interface{}) (string, pgx.Rows, error) {
	table, subTF, rate := orm.ResolveBarTable(fam, timeFrame)
	if subTF != "" && limit > 0 && rate > 1 {
		limit = rate * (limit + 1)
	}
	if limit > 0 {
		sql += fmt.Sprintf(" limit %v", limit)
	}
	sql = strings.Replace(sql, "$tbl", table, 1)
	rows, err := sess.DB.Query(ctx, sql, args...)
	return subTF, rows, err
}

// mapToKlines reads rows of (time, family columns...) into the legacy Kline shape through the family mapping.
func mapToKlines(fam *orm.BarFamily, rows pgx.Rows, err_ error) ([]*banexg.Kline, error) {
	if err_ != nil {
		return nil, err_
	}
	defer rows.Close()
	names := fam.Names
	var timeMS int64
	values := make([]any, len(names))
	targets := make([]any, 1+len(names))
	targets[0] = &timeMS
	for i := range values {
		targets[i+1] = &values[i]
	}
	valueMap := make(map[string]any, len(names))
	out := make([]*banexg.Kline, 0)
	for rows.Next() {
		clear(values)
		if err := rows.Scan(targets...); err != nil {
			return nil, err
		}
		for i, name := range names {
			valueMap[name] = values[i]
		}
		bar, err := fam.Kline(timeMS, valueMap)
		if err != nil {
			return nil, err
		}
		out = append(out, &bar)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, nil
}

/*
getUnFinish
Query the unfinished bars for a given period. The given period can be a preservation period of 1m, 5m, 15m, 1h, 1d; It can also be an aggregation period such as 4h, 3d
This method has two purposes: querying users for the latest data (possibly aggregation cycles); Calc updates the unfinished bar of the large cycle from the sub cycle (which cannot be an aggregation cycle)
The returned error indicates that the data does not exist
查询给定周期的未完成bar。给定周期可以是保存的周期1m,5m,15m,1h,1d；也可以是聚合周期如4h,3d
此方法两种用途：query用户查询最新数据（可能是聚合周期）；calc从子周期更新大周期的未完成bar（不可能是聚合周期）
返回的错误表示数据不存在
*/
func getUnFinish(ctx context.Context, sess *storage.Queries, sid int32, timeFrame string, startMS, endMS int64, mode string) (*banexg.Kline, int64, error) {
	if mode != "calc" && mode != "query" {
		panic(fmt.Sprintf("`mode` of getUnFinish must be calc/query, current: %s", mode))
	}
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	barEndMS := endMS
	if barEndMS <= startMS && tfMSecs > 0 {
		barEndMS = ormCatalog.On(sess).CalendarOf(sess.SymbolByID(sid)).Bind(tfMSecs).BarEnd(startMS)
	}

	nowMS := sess.KlineRuntimeOptions().Now()
	if barEndMS > 0 {
		nowMS = min(nowMS, barEndMS)
	}

	// 1) Read cached unfinish (kline_un) first. Only recompute when expired.
	cached, cachedStop, cachedExpire, err := On(sess).queryUnfinish(ctx, sid, timeFrame, startMS)
	if err != nil && !storage.IsNotFound(err) {
		return nil, 0, err
	}
	if cached != nil && cachedExpire != nil && *cachedExpire > nowMS {
		return cached, cachedStop, nil
	}
	if tfMSecs <= 60000 || mode != "query" {
		if cached != nil {
			return cached, cachedStop, nil
		}
		return nil, 0, nil
	}

	// 2) Recompute from smaller timeframes (15m -> 5m -> 1m ...), then write back with expire_ms.
	bar, stopMS, err := calcUnfinishFromSubs(ctx, sess, sid, timeFrame, startMS, barEndMS, nowMS)
	if err != nil {
		return nil, 0, err
	}
	if bar == nil {
		return nil, stopMS, nil
	}
	bar.Time = startMS

	// Best-effort cache update.
	if stopMS <= 0 {
		stopMS = nowMS
	}
	if err2 := On(sess).SetUnfinish(ctx, sid, timeFrame, stopMS, bar); err2 != nil {
		log.Warn("set unfinish fail", zap.Int32("sid", sid), zap.String("tf", timeFrame), zap.String("err", err2.Short()))
	}
	return bar, stopMS, nil
}

// UnfinishedBar is the bar the live worker last cached for (sid, timeframe) in kline_un / kline_un_q.
type UnfinishedBar struct {
	Bar *banexg.Kline
	// StopMS is the end of the data the bar has seen so far (the last sub-bar it was built from).
	StopMS int64
	// ExpireMS is when the cache entry stops being current: the worker rewrites it at least once a minute while
	// the bar is forming.
	ExpireMS int64
}

// ReadUnfinished reads the cached unfinished bar of (sid, timeframe) without computing or writing anything: the
// engine's own query (getUnFinish) refreshes an expired entry from the smaller timeframes and writes it back,
// which a read-only reader must not do. It returns nil when no bar is cached.
func (q Store) ReadUnfinished(ctx context.Context, sid int32, timeFrame string) (*UnfinishedBar, *errs.Error) {
	q.Queries = q.WithReadContext(ctx)
	bar, stop, expire, err := q.queryUnfinish(ctx, sid, timeFrame, 0)
	if err != nil {
		if storage.IsNotFound(err) {
			return nil, nil
		}
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	out := &UnfinishedBar{Bar: bar, StopMS: stop}
	if expire != nil {
		out.ExpireMS = *expire
	}
	return out, nil
}

func (q Store) queryUnfinish(ctx context.Context, sid int32, timeFrame string, barStartMS int64) (*banexg.Kline, int64, *int64, error) {
	return q.SeriesBackend().QueryUnfinish(ctx, q.Queries, sid, timeFrame, barStartMS)
}

func (q Store) queryUnfinishQuest(ctx context.Context, sid int32, timeFrame string, barStartMS int64) (*banexg.Kline, int64, *int64, error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "kline_un_q")
	if lockErr != nil {
		return nil, 0, nil, lockErr
	}
	defer unlock()
	row := q.DB.QueryRow(ctx, `SELECT cast(coalesce(bar_ts, ts) as long)/1000, open, high, low, close, volume, quote, buy_volume, trade_num, stop_ms, expire_ms
FROM (SELECT * FROM kline_un_q
  LATEST BY sid, timeframe WHERE sid = $1 AND timeframe = $2)
WHERE sid = $1 AND timeframe = $2 AND coalesce(is_deleted, false) = false
  AND cast(coalesce(bar_ts, ts) as long)/1000 >= $3`,
		sid, timeFrame, barStartMS,
	)
	return scanUnfinishBar(row)
}

func unfinishChain(timeFrame string) []string {
	if utils2.TFToSecs(timeFrame) <= utils2.SecsMin {
		return nil
	}
	out := make([]string, 0, 4)
	cur := timeFrame
	for {
		sub, _ := orm.GetSubTf(cur)
		if sub == "" {
			return out
		}
		out = append(out, sub)
		if sub == "1m" {
			return out
		}
		cur = sub
	}
}

func queryKlinesRange(ctx context.Context, sess *storage.Queries, sid int32, timeFrame string, startMS, endMS int64) ([]*banexg.Kline, error) {
	if startMS <= 0 || endMS <= startMS {
		return nil, nil
	}
	return On(sess).SeriesBackend().QueryKlinesRange(ctx, sess, sid, timeFrame, startMS, endMS)
}

func queryKlinesRangeQuest(ctx context.Context, sess *storage.Queries, sid int32, timeFrame string, startMS, endMS int64) ([]*banexg.Kline, error) {
	fam := On(sess).BarFamilyOf(sid)
	sql := fmt.Sprintf(`
select cast(ts as long)/1000,%s from $tbl
where sid=%d and ts >= cast(%v as timestamp) and ts < cast(%v as timestamp)
order by ts`, klineSelectProjection(fam.Names, false), sid, startMS*1000, endMS*1000)
	subTF, rows, err_ := queryHyper(ctx, sess, fam, timeFrame, sql, 0)
	klines, err := mapToKlines(fam, rows, err_)
	if err != nil {
		return nil, err
	}
	if subTF == "" || len(klines) == 0 {
		return klines, nil
	}
	// Safety: if queryHyper fell back to a smaller table, aggregate to requested timeframe.
	toTfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	fromTfMSecs := int64(utils2.TFToSecs(subTF) * 1000)
	exs := sess.SymbolByID(sid)
	var lastFinish bool
	klines, lastFinish = ohlcv.BuildOHLCV(klines, toTfMSecs, 0, nil, fromTfMSecs, ormCatalog.On(sess).CalendarOf(exs))
	if !lastFinish && len(klines) > 0 {
		klines = klines[:len(klines)-1]
	}
	return klines, nil
}

func calcUnfinishFromSubs(ctx context.Context, sess *storage.Queries, sid int32, timeFrame string, startMS, endMS, nowMS int64) (*banexg.Kline, int64, error) {
	chain := unfinishChain(timeFrame)
	if len(chain) == 0 {
		return nil, 0, nil
	}
	parts := make([]*banexg.Kline, 0, 32)
	curStart := startMS
	lastToMS := int64(0)
	cal := ormCatalog.On(sess).CalendarOf(sess.SymbolByID(sid))

	for _, tf := range chain {
		tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
		winEnd := cal.Bind(tfMSecs).Align(nowMS)
		if winEnd <= curStart {
			continue
		}
		klines, err := queryKlinesRange(ctx, sess, sid, tf, curStart, winEnd)
		if err != nil {
			return nil, 0, err
		}
		if len(klines) == 0 {
			continue
		}
		parts = append(parts, klines...)
		// Sub-bars are consumed up to the real end of the last one; the next chain link starts at its next bar.
		lastToMS = max(lastToMS, cal.Bind(tfMSecs).BarEnd(klines[len(klines)-1].Time))
		curStart = cal.Bind(tfMSecs).Next(klines[len(klines)-1].Time)
		if curStart >= nowMS {
			break
		}
	}

	// Include the unfinished bar of the smallest timeframe (typically 1m) if present.
	smallTF := chain[len(chain)-1]
	smallMSecs := int64(utils2.TFToSecs(smallTF) * 1000)
	unStart := cal.Bind(smallMSecs).Align(nowMS)
	if unStart >= curStart && unStart < endMS {
		unbar, unTo, _, err := On(sess).queryUnfinish(ctx, sid, smallTF, unStart)
		if err != nil && !storage.IsNotFound(err) {
			return nil, 0, err
		}
		if unbar != nil && unbar.Volume > 0 && unTo > unStart {
			parts = append(parts, unbar)
			lastToMS = max(lastToMS, unTo)
		}
	}

	if len(parts) == 0 {
		return nil, lastToMS, nil
	}

	// prices come from the parts that traded (see orm.mergeOHLCVCore); all parts when none did
	priced := parts
	if slices.ContainsFunc(parts, func(p *banexg.Kline) bool { return p.Volume > 0 }) {
		priced = slices.DeleteFunc(slices.Clone(parts), func(p *banexg.Kline) bool { return !(p.Volume > 0) })
	}
	res := &banexg.Kline{
		Time:  startMS,
		Open:  priced[0].Open,
		High:  priced[0].High,
		Low:   priced[0].Low,
		Close: priced[len(priced)-1].Close,
	}
	for _, p := range priced {
		res.High = max(res.High, p.High)
		res.Low = min(res.Low, p.Low)
	}
	for _, p := range parts {
		res.Volume += p.Volume
		res.Quote += p.Quote
		res.TradeNum += p.TradeNum
		res.BuyVolume += p.BuyVolume
	}
	return res, lastToMS, nil
}

func (q Store) SetUnfinish(ctx context.Context, sid int32, tf string, endMS int64, bar *banexg.Kline) *errs.Error {
	options, optionsErr := q.RequireKlineRuntimeOptions()
	if optionsErr != nil {
		return optionsErr
	}
	return q.SeriesBackend().SetUnfinish(ctx, q.Queries, sid, tf, endMS, bar, options)
}

func (q Store) setUnfinishQuest(ctx context.Context, sid int32, tf string, endMS int64, bar *banexg.Kline, options storage.KlineRuntimeOptions) *errs.Error {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "kline_un_q")
	if lockErr != nil {
		return storage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	// The cache entry expires at the next wall-clock minute: unrelated to any market's sessions.
	expireMS := calendar.FullDay.Bind(60000).Align(options.Now()) + 60000
	ts, err := q.ReserveMetadataVersions(ctx, "kline_un_q", 1, time.Time{})
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	_, err = q.DB.Exec(ctx, `INSERT INTO kline_un_q
(sid, timeframe, ts, stop_ms, expire_ms, open, high, low, close, volume, quote, buy_volume, trade_num, bar_ts, is_deleted)
VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, false)`,
		sid, tf, ts, endMS, expireMS,
		bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, bar.Quote, bar.BuyVolume, bar.TradeNum, time.UnixMilli(bar.Time).UTC(),
	)
	if err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

/*
InsertKLines
Only batch insert K-lines. To update associated information simultaneously, please use InsertKLinesAuto
只批量插入K线，如需同时更新关联信息，请使用InsertKLinesAuto
*/
func (q Store) InsertKLines(ctx context.Context, timeFrame string, sid int32, arr []*banexg.Kline) (int64, *errs.Error) {
	arrLen := len(arr)
	if arrLen == 0 {
		return 0, nil
	}
	if _, err := q.RequireKlineRuntimeOptions(); err != nil {
		return 0, err
	}
	fam := q.BarFamilyOf(sid)
	unlock, lockErr := q.TableReadLock(ctx, fam.Table(timeFrame))
	if lockErr != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return q.insertKLinesLocked(ctx, timeFrame, sid, arr)
}

// klineRows maps legacy K-lines of one instrument to rows of its bar family: the columns fed by a Kline member
// are set, the other family columns stay absent (written NULL, zero for ZeroFill columns).
func klineRows(fam *orm.BarFamily, sid int32, arr []*banexg.Kline) []*orm.DataSeries {
	rows := make([]*orm.DataSeries, 0, len(arr))
	block := make([]orm.DataSeries, len(arr))
	for i, bar := range arr {
		if bar == nil {
			continue
		}
		row := &block[i]
		row.Source, row.Sid, row.TimeMS, row.Closed = orm.SeriesSourceKline, sid, bar.Time, true
		row.Values = fam.KlineValues(bar)
		rows = append(rows, row)
	}
	return rows
}

// insertKLinesLocked writes rows while the caller holds the target table read lock.
func (q Store) insertKLinesLocked(ctx context.Context, timeFrame string, sid int32, arr []*banexg.Kline) (int64, *errs.Error) {
	arrLen := len(arr)
	if arrLen == 0 {
		return 0, nil
	}
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	startMS, endMS := arr[0].Time, arr[arrLen-1].Time+tfMSecs
	log.Debug("insert klines", zap.String("tf", timeFrame), zap.Int32("sid", sid),
		zap.Int("num", arrLen), zap.Int64("start", startMS), zap.Int64("end", endMS))
	fam := q.BarFamilyOf(sid)
	return q.insertOHLCVRowsLocked(ctx, fam, timeFrame, klineRows(fam, sid, arr))
}

/*
InsertKLinesAuto
Insert K-line into the database and call updateKRange to update associated information
Before calling this method, it is necessary to determine whether it already exists in the database through GetKlineRange to avoid duplicate insertions
插入K线到数据库，同时调用UpdateKRange更新关联信息
调用此方法前必须通过GetKlineRange自行判断数据库中是否已存在，避免重复插入
*/
func (q Store) InsertKLinesAuto(ctx context.Context, timeFrame string, exs *orm.Instrument, arr []*banexg.Kline, aggBig bool) (int64, *errs.Error) {
	if len(arr) == 0 {
		return 0, nil
	}
	if _, err := q.RequireKlineRuntimeOptions(); err != nil {
		return 0, err
	}
	tblName := exs.BarTable(timeFrame)
	unlock, lockErr := q.TableReadLock(ctx, tblName)
	if lockErr != nil {
		return 0, storage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	startMS := arr[0].Time
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	endMS := ormCatalog.On(q.Queries).CalendarOf(exs).Bind(tfMSecs).Next(arr[len(arr)-1].Time)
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
	fam := exs.BarFamily()
	num, err := On(write).insertOHLCVRowsLocked(ctx, fam, timeFrame, klineRows(fam, exs.ID, arr))
	if err != nil {
		return num, err
	}
	if err = On(write).finalizeKlineInsert(ctx, exs, timeFrame, startMS, endMS, arr[len(arr)-1].Time, insTs, aggBig); err != nil {
		return num, err
	}
	if err_ := unit.Commit(ctx); err_ != nil {
		return num, storage.NewDbErr(core.ErrDbExecFail, err_)
	}
	return num, nil
}

// finalizeKlineInsert makes a finished insert durable and visible: it waits until the written rows are readable,
// records the covered range, waits for the coverage and releases the insert lease. ctx bounds the waits; the
// lease row is deleted even when ctx is cancelled, so an aborted insert does not hold the lease until its grace
// period.
func (q Store) finalizeKlineInsert(ctx context.Context, exs *orm.Instrument, timeFrame string, startMS, endMS, lastMS int64,
	insTs time.Time, aggBig bool) (outErr *errs.Error) {
	defer func() {
		if outErr != nil {
			_ = q.ReleaseInsertOwnership(exs.ID, timeFrame, insTs)
		}
	}()
	if err := q.SeriesBackend().AwaitKlineTimestamp(ctx, q.Queries, exs.ID, timeFrame, lastMS); err != nil {
		return err
	}
	if err := q.UpdateKRange(ctx, exs, timeFrame, startMS, endMS, aggBig); err != nil {
		return err
	}
	if err := q.SeriesBackend().AwaitKlineCoverage(ctx, q.Queries, exs.ID, timeFrame, startMS, endMS); err != nil {
		return err
	}
	if err := q.DelInsKline(context.WithoutCancel(ctx), exs.ID, timeFrame, insTs); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

/*
UpdateKRange
1. Update the effective range of the K-line
2. Search for holes and update Khole
3. Update continuous aggregation with larger cycles
1. 更新K线的有效区间
2. 搜索空洞，更新Khole
3. 更新更大周期的连续聚合
*/
func (q Store) UpdateKRange(ctx context.Context, exs *orm.Instrument, timeFrame string, startMS, endMS int64, aggBig bool, skipHoles ...bool) *errs.Error {
	if _, err := q.RequireKlineRuntimeOptions(); err != nil {
		return err
	}
	// Record data ranges in sranges (non-contiguous allowed).
	if err := q.updateKLineRange(ctx, exs.ID, timeFrame, startMS, endMS); err != nil {
		return err
	}
	// Search for holes and update sranges (has_data=false).
	// Skip when caller handles holes separately (e.g. downOHLCV2DBRange),
	// to avoid QuestDB WAL lag causing freshly inserted bars to appear missing.
	if len(skipHoles) == 0 || !skipHoles[0] {
		if err := q.UpdateKHoles(ctx, exs.ID, timeFrame, startMS, endMS, true); err != nil {
			return err
		}
	}
	if !aggBig {
		return nil
	}
	// Update a larger super table
	// 更新更大的超表
	return q.UpdateBigHyper(ctx, exs, timeFrame, startMS, endMS)
}

// CalcKLineRanges returns the stored [first bar, end of last bar) of every sid of sids for timeFrame, read from
// the bar tables: the family table of each sid, or every family table when sids is empty.
func (q Store) CalcKLineRanges(ctx context.Context, timeFrame string, sids map[int32]bool) (map[int32][2]int64, *errs.Error) {
	res := make(map[int32][2]int64)
	if len(sids) == 0 {
		for _, fam := range orm.BarFamilyList {
			if err := q.calcBarTableRanges(ctx, fam.Table(timeFrame), timeFrame, nil, res); err != nil {
				return res, err
			}
		}
		return res, nil
	}
	groups := q.groupSidsByFamily(sids)
	for _, fam := range orm.BarFamilyList {
		if len(groups[fam]) == 0 {
			continue
		}
		if err := q.calcBarTableRanges(ctx, fam.Table(timeFrame), timeFrame, groups[fam], res); err != nil {
			return res, err
		}
	}
	return res, nil
}

// calcBarTableRanges adds the stored range of every sid of one bar table (limited to sids when given) to res.
func (q Store) calcBarTableRanges(ctx context.Context, tblName, timeFrame string, sids map[int32]bool, res map[int32][2]int64) *errs.Error {
	where := ""
	if len(sids) > 0 {
		list := make([]string, 0, len(sids))
		for sid := range sids {
			list = append(list, strconv.Itoa(int(sid)))
		}
		where = " where sid in (" + strings.Join(list, ",") + ")"
	}
	sql := q.SeriesBackend().SidTimeRangeSQL(tblName, where)
	rows, err_ := q.DB.Query(ctx, sql)
	if err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	defer rows.Close()
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	for rows.Next() {
		var sid int32
		var realStart, realEnd int64
		if err_ = rows.Scan(&sid, &realStart, &realEnd); err_ != nil {
			return storage.NewDbErr(core.ErrDbReadFail, err_)
		}
		res[sid] = [2]int64{realStart, realEnd + tfMSecs}
	}
	if err_ = rows.Err(); err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	return nil
}

func (q Store) updateKLineRange(ctx context.Context, sid int32, timeFrame string, startMS, endMS int64) *errs.Error {
	// QuestDB + sranges: record the data range (non-contiguous allowed).
	if startMS <= 0 || endMS <= startMS {
		return nil
	}
	if err := q.UpdateSRanges(ctx, sid, q.BarTable(sid, timeFrame), timeFrame, startMS, endMS, true); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (q Store) UpdateBigHyper(ctx context.Context, exs *orm.Instrument, timeFrame string, startMS, endMS int64) *errs.Error {
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	cal := ormCatalog.On(q.Queries).CalendarOf(exs)
	aggTfs := map[string]bool{timeFrame: true}
	aggJobs := make([]*orm.KlineAgg, 0)
	for _, item := range orm.AggList {
		if item.MSecs <= tfMSecs {
			//Skipping small dimensions; Skip irrelevant continuous aggregation
			//跳过过小维度；跳过无关的连续聚合
			continue
		}
		startAlignMS := cal.Bind(item.MSecs).Align(startMS)
		endAlignMS := cal.Bind(item.MSecs).Align(endMS)
		if _, ok := aggTfs[item.AggSource(cal)]; ok && startAlignMS < endAlignMS {
			// startAlign < endAlign说明：插入的数据所属bar刚好完成
			aggTfs[item.TimeFrame] = true
			aggJobs = append(aggJobs, item)
		}
	}
	if len(aggJobs) > 0 {
		for _, item := range aggJobs {
			err := q.refreshAgg(ctx, item, exs.ID, startMS, endMS, "", true)
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// UpdateBigHyperWritten rebuilds the coarser timeframes after a download of fetched stored bars of timeFrame only
// inside written, the [first bar, end of last bar) span of what it stored (zero: nothing). Unlike UpdateBigHyper,
// buckets outside written keep their stored bars, which may have come from the venue directly. A bucket the fetched
// range starts inside of is also built when it has no bar yet: the download may have completed it without
// storing a bar in it.
func (q Store) UpdateBigHyperWritten(ctx context.Context, exs *orm.Instrument, timeFrame string, fetched, written orm.MSRange) *errs.Error {
	tfMSecs := int64(utils2.TFToSecs(timeFrame) * 1000)
	cal := ormCatalog.On(q.Queries).CalendarOf(exs)
	delistMS, delistErr := q.SeriesBackend().DelistMS(ctx, q.Queries, exs.ID, exs)
	if delistErr != nil {
		return delistErr
	}
	aggTfs := map[string]bool{timeFrame: true}
	for _, item := range orm.AggList {
		if item.MSecs <= tfMSecs || !aggTfs[item.AggSource(cal)] {
			continue
		}
		aggTfs[item.TimeFrame] = true
		grid := cal.Bind(item.MSecs)
		closedEnd := aggClosedEnd(cal, item.MSecs, fetched.Stop, delistMS)
		var start, end int64
		if written.Stop > written.Start {
			start = grid.Align(written.Start)
			end = min(grid.Next(grid.Align(cal.Bind(tfMSecs).Prev(written.Stop))), closedEnd)
		}
		head := grid.Align(fetched.Start)
		if headEnd := min(grid.Next(head), closedEnd); head < fetched.Start && head < headEnd && (start >= end || head < start) {
			has, err := q.hasStoredBar(ctx, exs, item.TimeFrame, head, headEnd)
			if err != nil {
				return err
			}
			if !has {
				if start < end && headEnd >= start {
					start = head
				} else if err = q.refreshAggWindow(ctx, item, exs, cal, head, headEnd, "", delistMS); err != nil {
					return err
				}
			}
		}
		if start < end {
			if err := q.refreshAggWindow(ctx, item, exs, cal, start, end, "", delistMS); err != nil {
				return err
			}
		}
	}
	return nil
}

// hasStoredBar reports whether timeFrame holds a bar labelled inside [startMS, endMS). The table's pending writes
// are applied first (QuestDB WAL): a lagging read would let the bar be overwritten; on timeout nothing is written.
func (q Store) hasStoredBar(ctx context.Context, exs *orm.Instrument, timeFrame string, startMS, endMS int64) (bool, *errs.Error) {
	if err := q.SeriesBackend().AwaitTableWal(ctx, q.Queries, exs.BarTable(timeFrame),
		fmt.Sprintf("stored bar sid=%d tf=%s", exs.ID, timeFrame)); err != nil {
		return false, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	times, err := q.GetKLineTimes(ctx, exs.ID, timeFrame, startMS, endMS)
	return len(times) > 0, err
}

// aggClosedEnd is the end of the buckets of length tfMSecs that source data up to orgEndMS completes: unfinished
// ones are left out, except the last bar of a market that ended inside it.
func aggClosedEnd(cal *calendar.Calendar, tfMSecs, orgEndMS, delistMS int64) int64 {
	grid := cal.Bind(tfMSecs)
	endMS := grid.Align(orgEndMS)
	if cal.Full() {
		return aggregateEndForTerminalDelist(orgEndMS, endMS, delistMS, tfMSecs)
	}
	if orgEndMS >= delistMS && delistMS > endMS && delistMS < grid.BarEnd(endMS) {
		return grid.Next(endMS)
	}
	return endMS
}

func (q Store) refreshAgg(ctx context.Context, item *orm.KlineAgg, sid int32, orgStartMS, orgEndMS int64, aggFrom string, isCont bool) *errs.Error {
	tfMSecs := item.MSecs
	exs := q.SymbolByID(sid)
	cal := ormCatalog.On(q.Queries).CalendarOf(exs)
	startMS := cal.Bind(tfMSecs).Align(orgStartMS)
	var endMS int64
	delistMS, delistErr := q.SeriesBackend().DelistMS(ctx, q.Queries, sid, exs)
	if delistErr != nil {
		return delistErr
	}
	endMS = aggClosedEnd(cal, tfMSecs, orgEndMS, delistMS)
	if startMS == endMS && endMS < orgStartMS {
		// 没有出现新的完成的bar数据，无需更新
		// 前2个相等，说明：插入的数据所属bar尚未完成。
		// start_ms < org_start_ms说明：插入的数据不是所属bar的第一个数据
		return nil
	}
	// It is possible that startMs happens to be the beginning of the next bar, and the previous one requires -1
	// 有可能startMs刚好是下一个bar的开始，前一个需要-1
	return q.refreshAggWindow(ctx, item, exs, cal, cal.Bind(tfMSecs).Prev(startMS), endMS, aggFrom, delistMS)
}

// refreshAggWindow rebuilds the bars of item labelled inside [aggStart, endMS), extended over the parts beyond
// the stored coarse range that would otherwise leave a void.
func (q Store) refreshAggWindow(ctx context.Context, item *orm.KlineAgg, exs *orm.Instrument, cal *calendar.Calendar,
	aggStart, endMS int64, aggFrom string, delistMS int64) *errs.Error {
	sid := exs.ID
	oldStart, oldEnd := q.GetKlineRange(ctx, sid, item.TimeFrame)
	if oldStart > 0 && oldEnd > oldStart {
		// Avoid voids or data errors
		// 避免出现空洞或数据错误
		aggStart = min(aggStart, oldEnd)
		endMS = max(endMS, oldStart)
	}
	if aggFrom == "" {
		aggFrom = item.AggSource(cal)
	}
	if aggFrom == "" {
		return nil
	}
	return q.SeriesBackend().AggregateBars(ctx, q.Queries, &aggJob{item: item, exs: exs, cal: cal, sid: sid, aggStart: aggStart, endMS: endMS,
		aggFrom: aggFrom, delistMS: delistMS})
}

// aggJob is one resolved aggregation window of refreshAgg: bars of item.TimeFrame labelled inside
// [aggStart, endMS) are rebuilt from the stored aggFrom bars of exs.
type aggJob struct {
	item     *orm.KlineAgg
	exs      *orm.Instrument
	cal      *calendar.Calendar
	sid      int32
	aggStart int64
	endMS    int64
	aggFrom  string
	delistMS int64
}

func (q Store) refreshAggQuest(ctx context.Context, job *aggJob) *errs.Error {
	item, exs, cal, sid := job.item, job.exs, job.cal, job.sid
	aggStart, endMS, aggFrom := job.aggStart, job.endMS, job.aggFrom
	tfMSecs := item.MSecs
	fam := exs.BarFamily()
	fromTbl := fam.Table(aggFrom)
	var sourceColumns []qdbx.Column
	var src []*orm.DataSeries
	readErr := func() error {
		unlock, lockErr := q.TableReadLock(ctx, fromTbl)
		if lockErr != nil {
			return lockErr
		}
		defer unlock()
		var err error
		sourceColumns, err = qdbx.QueryColumns(ctx, q.DB, fromTbl)
		if err != nil {
			return err
		}
		queryText, fields, err := buildQuestKlineAggregateQuery(fromTbl, sourceColumns)
		if err != nil {
			return err
		}
		rows, err := q.DB.Query(ctx, queryText, sid, time.UnixMilli(aggStart).UTC(), time.UnixMilli(endMS).UTC())
		src, err = MapToSeriesFieldsWithContext(ctx, exs, aggFrom, fields, rows, err)
		return err
	}()
	err_ := readErr
	if err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	aggBars, aggErr := completeAggBars(exs, cal, item, src, aggFrom, aggStart, endMS)
	if aggErr != nil || len(aggBars) == 0 {
		return aggErr
	}
	// A bucket the source was only partly fetched for must not overwrite its stored bar.
	unknown, unknownErr := q.unknownAggBuckets(ctx, job, incompleteAggBuckets(job, src))
	if unknownErr != nil {
		return unknownErr
	}
	if aggBars = dropAggBars(aggBars, unknown); len(aggBars) == 0 {
		return nil
	}
	values, normalizeErr := normalizeOHLCVSeries(aggBars, sid)
	if normalizeErr != nil {
		return normalizeErr
	}
	targetTbl := fam.Table(item.TimeFrame)
	unlock, lockErr := q.TableReadLock(ctx, targetTbl)
	if lockErr != nil {
		return storage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	if err := ensureQuestKlineExtraColumns(ctx, q.Queries, fam, targetTbl, sourceColumns); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	if err := q.keepQuestAggExtras(ctx, fam, targetTbl, sid, values); err != nil {
		return err
	}
	if _, insertErr := q.insertOHLCVRowsLocked(ctx, fam, item.TimeFrame, values); insertErr != nil {
		return insertErr
	}
	// Use actual inserted bar range for srange update
	// 使用实际插入的bar范围更新srange
	if err := waitForQuestKlineTimestampVisible(ctx, q.Queries, sid, item.TimeFrame, aggBars[len(aggBars)-1].TimeMS); err != nil {
		return err
	}
	// Update the effective range of intervals
	// 更新有效区间范围
	for _, run := range aggBarRuns(cal, tfMSecs, aggBars, unknown) {
		if rangeErr := q.updateKLineRange(ctx, sid, item.TimeFrame, run[0], run[1]); rangeErr != nil {
			return rangeErr
		}
		if err := waitForQuestKlineCoverageVisible(ctx, q.Queries, sid, item.TimeFrame, run[0], run[1]); err != nil {
			return err
		}
		// Buckets without any source bar inside the run are holes unless a bar was stored there directly, as on
		// TimescaleDB. Only the stored rows can tell, so they are read just when the run has such buckets.
		if aggRunHasHole(cal, tfMSecs, aggBars, run) {
			if err := q.repairAggHoles(ctx, sid, item.TimeFrame, targetTbl, run); err != nil {
				return err
			}
		}
	}
	return nil
}

// repairAggHoles rewrites the coverage of an aggregated run from the stored bars. All writes of the table, of this
// batch and of others, must be applied first: a bar not yet visible would be recorded as a hole. A timeout writes
// nothing and keeps the recovery marker of the job.
func (q Store) repairAggHoles(ctx context.Context, sid int32, timeFrame, table string, run [2]int64) *errs.Error {
	if err := q.SeriesBackend().AwaitTableWal(ctx, q.Queries, table,
		fmt.Sprintf("aggregated bars sid=%d tf=%s", sid, timeFrame)); err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return q.RepairKlineRangeFromPhysical(ctx, sid, timeFrame, run[0], run[1])
}

// aggRunHasHole reports whether bars miss an expected bucket inside the run.
func aggRunHasHole(cal *calendar.Calendar, tfMSecs int64, bars []*orm.DataSeries, run [2]int64) bool {
	times := make([]int64, 0, len(bars))
	for _, bar := range bars {
		times = append(times, bar.TimeMS)
	}
	return len(orm.BarHoles(cal, times, tfMSecs, run[0], run[1])) > 0
}

// keepQuestAggExtras copies into the bars about to be written the stored values of the extension columns of
// targetTbl they have no value for. A QuestDB upsert replaces the whole row, so a column added to that timeframe
// only (KLineSeriesStore) would otherwise become NULL on every rebuilt bar. The table's pending writes are
// awaited first: a lagging read would lose the same values.
func (q Store) keepQuestAggExtras(ctx context.Context, fam *orm.BarFamily, targetTbl string, sid int32, bars []*orm.DataSeries) *errs.Error {
	columns, err := qdbx.QueryColumns(ctx, q.DB, targetTbl)
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	extras := questKlineExtraColumns(fam, columns)
	if len(extras) == 0 || len(bars) == 0 {
		return nil
	}
	if err = storage.WaitForQuestWalApplied(ctx, q.Queries, targetTbl, "kline extension columns"); err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	names := make([]string, len(extras))
	for i, column := range extras {
		names[i] = column.Name
	}
	rows, err := q.DB.Query(ctx, fmt.Sprintf("SELECT cast(ts as long)/1000, %s FROM %s WHERE sid = $1 AND ts >= $2 AND ts <= $3",
		strings.Join(QuoteSeriesFields(names), ", "), storage.QuoteIdent(targetTbl)),
		sid, time.UnixMilli(bars[0].TimeMS).UTC(), time.UnixMilli(bars[len(bars)-1].TimeMS).UTC())
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return fillStoredExtras(rows, names, bars)
}

// fillStoredExtras reads rows of (bar time, names...) and sets on the bars the values they have none for.
func fillStoredExtras(rows pgx.Rows, names []string, bars []*orm.DataSeries) *errs.Error {
	defer rows.Close()
	byTime := make(map[int64]*orm.DataSeries, len(bars))
	for _, bar := range bars {
		byTime[bar.TimeMS] = bar
	}
	for rows.Next() {
		stored, err := rows.Values()
		if err != nil {
			return storage.NewDbErr(core.ErrDbReadFail, err)
		}
		at, _ := stored[0].(int64)
		bar := byTime[at]
		if bar == nil {
			continue
		}
		for i, name := range names {
			if bar.Values[name] == nil && stored[i+1] != nil {
				bar.Values[name] = stored[i+1]
			}
		}
	}
	if err := rows.Err(); err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return nil
}

// incompleteAggBuckets are the labels of the buckets of job's window that hold some of the source bars src
// (ordered by time), but fewer than their length takes.
func incompleteAggBuckets(job *aggJob, src []*orm.DataSeries) []int64 {
	grid := job.cal.Bind(job.item.MSecs)
	fromMSecs := int64(utils2.TFToSecs(job.aggFrom) * 1000)
	var out []int64
	for i := 0; i < len(src); {
		bar := grid.Align(src[i].TimeMS)
		next, first := grid.Next(bar), i
		for i < len(src) && src[i].TimeMS < next {
			i++
		}
		if bar >= job.aggStart && next <= job.endMS && int64(i-first) < (grid.BarEnd(bar)-bar)/fromMSecs {
			out = append(out, bar)
		}
	}
	return out
}

// unknownAggBuckets returns those incomplete buckets (ascending labels) whose source coverage does not span
// their tradable time: the missing source bars may never have been fetched (a download starting inside the
// bucket), so they prove nothing about the bar of job.item. Its stored bar is neither rewritten nor removed and
// no gap is recorded. Buckets of a covered source that lacks bars are real and aggregate as usual.
func (q Store) unknownAggBuckets(ctx context.Context, job *aggJob, incomplete []int64) (map[int64]bool, *errs.Error) {
	if len(incomplete) == 0 {
		return nil, nil
	}
	grid := job.cal.Bind(job.item.MSecs)
	fromMSecs := int64(utils2.TFToSecs(job.aggFrom) * 1000)
	ranges, err := q.ListSRanges(ctx, job.sid, job.exs.BarTable(job.aggFrom), job.aggFrom,
		incomplete[0], grid.BarEnd(incomplete[len(incomplete)-1]))
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	// A recorded hole shorter than a bucket is a gap inside the fetched data. A longer one may simply never
	// have been fetched (repair-ranges and correct record everything between two downloads as a hole).
	covered := make([]orm.MSRange, 0, len(ranges))
	for _, r := range ranges {
		if r.HasData || r.StopMs-r.StartMs < job.item.MSecs {
			covered = append(covered, orm.MSRange{Start: r.StartMs, Stop: r.StopMs})
		}
	}
	covered = orm.MergeMSRanges(covered)
	unknown := make(map[int64]bool)
	for _, bar := range incomplete {
		start, stop := bar, grid.BarEnd(bar)
		// nothing trades before the listing or after the delisting, so nothing is missing there
		if job.exs != nil && job.exs.ListMs > start {
			start = (job.exs.ListMs + fromMSecs - 1) / fromMSecs * fromMSecs
		}
		if job.delistMS > 0 {
			stop = min(stop, job.delistMS)
		}
		if start < stop && len(orm.SubtractMSRanges(orm.MSRange{Start: start, Stop: stop}, covered)) > 0 {
			unknown[bar] = true
		}
	}
	return unknown, nil
}

// dropAggBars removes the bars of the unknown buckets.
func dropAggBars(bars []*orm.DataSeries, unknown map[int64]bool) []*orm.DataSeries {
	if len(unknown) == 0 {
		return bars
	}
	return slices.DeleteFunc(bars, func(bar *orm.DataSeries) bool { return unknown[bar.TimeMS] })
}

// aggBarRuns are the [start, end) ranges of the written bars, split wherever an unknown bucket lies between
// two of them so that no coverage is recorded for it.
func aggBarRuns(cal *calendar.Calendar, tfMSecs int64, bars []*orm.DataSeries, unknown map[int64]bool) [][2]int64 {
	grid := cal.Bind(tfMSecs)
	var runs [][2]int64
	for _, bar := range bars {
		stop := grid.Next(bar.TimeMS)
		split := len(runs) == 0
		for label := range unknown {
			split = split || (label < bar.TimeMS && label >= runs[len(runs)-1][1])
		}
		if split {
			runs = append(runs, [2]int64{bar.TimeMS, stop})
		} else {
			runs[len(runs)-1][1] = stop
		}
	}
	return runs
}

// completeAggBars aggregates the stored bars src of timeframe aggFrom into the bars of item with the
// instrument's calendar and returns the complete ones labelled inside [aggStart, endMS).
func completeAggBars(exs *orm.Instrument, cal *calendar.Calendar, item *orm.KlineAgg, src []*orm.DataSeries, aggFrom string,
	aggStart, endMS int64) ([]*orm.DataSeries, *errs.Error) {
	if len(src) == 0 {
		return nil, nil
	}
	tfMSecs := item.MSecs
	fromTfMSecs := int64(utils2.TFToSecs(aggFrom) * 1000)
	aggBars, _, err := orm.ResampleDataSeries(exs, item.TimeFrame, src, nil, tfMSecs, 0, fromTfMSecs, cal, false)
	if err != nil {
		return nil, errs.New(core.ErrInvalidBars, err)
	}
	// Keep the bars whose bucket closed inside [aggStart, endMS), also a last one with trailing minutes missing: the
	// caller leaves out the buckets whose missing part was never fetched (unknownAggBuckets).
	cut := aggBars[:0]
	for _, b := range aggBars {
		if b.TimeMS < aggStart {
			continue
		}
		if cal.Bind(tfMSecs).Next(b.TimeMS) > endMS {
			break
		}
		cut = append(cut, b)
	}
	return cut, nil
}

// refreshAggSessionPg rebuilds the bars of item labelled inside [aggStart, endMS) for an instrument with a
// session calendar on TimescaleDB: the source bars are read, bucketed by the calendar in Go and written back in
// the caller's transaction. Bars whose source rows no longer make a complete bar are removed, like the SQL path does.
func (q Store) refreshAggSessionPg(ctx context.Context, item *orm.KlineAgg, exs *orm.Instrument, cal *calendar.Calendar, aggStart, endMS int64, aggFrom string,
	delistMS int64) *errs.Error {
	if exs == nil || aggStart >= endMS {
		return nil
	}
	// Every family and extension column is read and aggregated by its rule, not only the Kline members.
	fam := exs.BarFamily()
	extras, extraTypes, extraErr := q.pgKlineExtras(ctx, fam, fam.Table(aggFrom))
	if extraErr != nil {
		return extraErr
	}
	src, _, err_ := q.querySeriesPg(ctx, exs, aggFrom, append(slices.Clone(fam.Names), extras...), aggStart, endMS, 0, false, false)
	if err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	aggBars, err := completeAggBars(exs, cal, item, src, aggFrom, aggStart, endMS)
	if err != nil {
		return err
	}
	if err := q.preparePgAggExtras(ctx, fam, fam.Table(item.TimeFrame), exs.ID, extras, extraTypes, aggBars); err != nil {
		return err
	}
	// Only buckets with source rows are removed: a bucket without any proves nothing about its stored bar, and
	// neither does a partly fetched one.
	job := &aggJob{item: item, exs: exs, cal: cal, sid: exs.ID, aggStart: aggStart, endMS: endMS, aggFrom: aggFrom, delistMS: delistMS}
	unknown, err := q.unknownAggBuckets(ctx, job, incompleteAggBuckets(job, src))
	if err != nil {
		return err
	}
	aggBars = dropAggBars(aggBars, unknown)
	bind := cal.Bind(item.MSecs)
	for i := 0; i < len(src); {
		bar := bind.Align(src[i].TimeMS)
		next := bind.Next(bar)
		for i < len(src) && src[i].TimeMS < next {
			i++
		}
		if bar < aggStart || bar >= endMS || unknown[bar] {
			continue
		}
		if err = delKLinesPg(ctx, q.Queries, item.TimeFrame, exs.ID, bar, next); err != nil {
			return err
		}
	}
	if len(aggBars) == 0 {
		return nil
	}
	values, err := normalizeOHLCVSeries(aggBars, exs.ID)
	if err != nil {
		return err
	}
	if _, err = q.insertOHLCVRowsLocked(ctx, fam, item.TimeFrame, values); err != nil {
		return err
	}
	for _, run := range aggBarRuns(cal, item.MSecs, aggBars, unknown) {
		if err = q.RepairKlineRangeFromPhysical(ctx, exs.ID, item.TimeFrame, run[0], run[1]); err != nil {
			return err
		}
	}
	return nil
}

func aggregateEndForTerminalDelist(orgEndMS, alignedEndMS, delistMS, timeframeMS int64) int64 {
	if orgEndMS >= delistMS && allowPartialTerminalAggregate(delistMS, alignedEndMS, timeframeMS) {
		return alignedEndMS + timeframeMS
	}
	return alignedEndMS
}

func (q Store) getKlineNumQuest(ctx context.Context, sid int32, timeFrame string, start, end int64) int {
	sql := fmt.Sprintf("select count(0) from %s where sid=%v and ts>=cast(%v as timestamp) and ts<cast(%v as timestamp)",
		q.BarTable(sid, timeFrame), sid, start*1000, end*1000)
	row := q.DB.QueryRow(ctx, sql)
	var num int
	_ = row.Scan(&num)
	return num
}

/*
GetDownTF
Returns the timeframe to download for timeFrame: the longest of 1d, 1h, 15m and 1m that divides it exactly. Any
timeframe of whole minutes can be served this way; longer bars are aggregated from the downloaded ones.

	返回指定周期应下载的周期：1d、1h、15m、1m 中能整除它的最大者。
	任意整分钟周期都可支持，大周期由下载的小周期聚合得到。
*/
func GetDownTF(timeFrame string) (string, *errs.Error) {
	secs, err := utils2.TFToSecSafe(timeFrame)
	if err != nil || secs < utils2.SecsMin || secs%utils2.SecsMin > 0 {
		return "", errs.NewMsg(core.ErrInvalidTF, "invalid tf: %s", timeFrame)
	}
	switch {
	case secs%utils2.SecsDay == 0:
		return "1d", nil
	case secs%utils2.SecsHour == 0:
		return "1h", nil
	case secs%(utils2.SecsMin*15) == 0:
		return "15m", nil
	}
	return "1m", nil
}

// GetDownTFFor returns the stored timeframe that is downloaded to serve timeFrame for an instrument. Around the
// clock it is GetDownTF. On a session calendar every intraday timeframe is built from downloaded 1m bars, whose
// labels are unambiguous, and whole days are served by downloaded daily bars (see sessionAggFrom).
func GetDownTFFor(exs *orm.Instrument, timeFrame string) (string, *errs.Error) {
	downTF, err := GetDownTF(timeFrame)
	if err != nil || exs.Calendar().Full() {
		return downTF, err
	}
	if downTF == "1d" {
		return "1d", nil
	}
	return "1m", nil
}

/*
DelKLines
通过重写表的方式删除指定sid的K线数据（QuestDB不支持对WAL表直接DELETE）。
delSids为本次需要删除的sid集合；validSids = 表中已有sids - delSids。

调用此函数前，DelKData已经通过DelKInfo对delSids的sranges做了soft-delete。
由于kline表的任何读取路径都必须先查sranges确认数据范围，sranges已删除意味着
这些"幽灵行"永远不会被读到。因此：
- 若删除比例 < 50%（删除量偏少），跳过重写，sranges层面的删除已足够保证正确性；
- 若删除比例 >= 50%（删除量较多），执行重写以回收磁盘空间。
*/
func (q Store) DelKLines(ctx context.Context, timeFrame string, delSids map[int32]bool) *errs.Error {
	// Each sid is removed from the table of its family; a sid the catalog no longer knows may live in any
	// family, so it is removed from all of them.
	for _, fam := range orm.BarFamilyList {
		sids := make(map[int32]bool)
		for sid, del := range delSids {
			if ins := q.SymbolByID(sid); del && (ins == nil || ins.BarFamily() == fam) {
				sids[sid] = true
			}
		}
		if len(sids) == 0 {
			continue
		}
		if err := q.delBarTableSids(ctx, fam, timeFrame, sids); err != nil {
			return err
		}
	}
	return nil
}

// delBarTableSids removes the rows of delSids from one family table (see DelKLines).
func (q Store) delBarTableSids(ctx context.Context, fam *orm.BarFamily, timeFrame string, delSids map[int32]bool) *errs.Error {
	return q.SeriesBackend().DelBarTableSids(ctx, q.Queries, fam, timeFrame, delSids)
}

// sidRowCount is the number of rows one series id holds in a bar table.
type sidRowCount struct {
	sid   int32
	count int64
}

// barDeleteAction is what DelKLines does to a QuestDB bar table after the rows per sid were counted.
type barDeleteAction int

const (
	// barDeleteNone: the table holds no rows.
	barDeleteNone barDeleteAction = iota
	// barDeleteTruncate: every sid is deleted, the table is recreated empty.
	barDeleteTruncate
	// barDeleteRewrite: the table is rewritten with the kept sids only.
	barDeleteRewrite
)

// barDeletePlan is the decision of delBarTableSidsQuest for one table. It is a pure function of the counted rows.
type barDeletePlan struct {
	action     barDeleteAction
	validSids  []string        // kept sids in scan order
	keepCounts map[int32]int64 // rows of every kept sid
	total      int64
	keep       int64
	remove     int64
	ratio      float64 // removed share of the rows
	estSecs    float64 // rough rewrite time (QuestDB copies about a million rows per second)
	predicate  string  // selects the kept rows (rewrite only)
}

// planBarDelete decides what to do with a table whose rows per sid are counts when delSids are deleted:
// nothing when no row belongs to them, a truncate when no sid stays and a rewrite otherwise. Every removed row has
// to leave the table however few they are: readers, aggregation and `kline correct` read the bar tables, not
// sranges.
func planBarDelete(counts []sidRowCount, delSids map[int32]bool) barDeletePlan {
	plan := barDeletePlan{keepCounts: make(map[int32]int64)}
	for _, item := range counts {
		plan.total += item.count
		if !delSids[item.sid] {
			plan.validSids = append(plan.validSids, strconv.Itoa(int(item.sid)))
			plan.keepCounts[item.sid] = item.count
			plan.keep += item.count
		}
	}
	plan.remove = plan.total - plan.keep
	if plan.remove == 0 {
		plan.action = barDeleteNone
		return plan
	}
	if len(plan.validSids) == 0 {
		plan.action = barDeleteTruncate
		return plan
	}
	plan.ratio = float64(plan.remove) / float64(plan.total)
	plan.estSecs = float64(plan.keep) / 1_000_000
	if plan.estSecs < 1 {
		plan.estSecs = 1
	}
	plan.predicate = fmt.Sprintf("%s IN (%s)", storage.QuoteIdent("sid"), strings.Join(plan.validSids, ","))
	plan.action = barDeleteRewrite
	return plan
}

// scanQuestSidCounts counts the rows per sid of tblName in one scan. It does not rely on sranges, so a WAL lag
// cannot show an already deleted sid.
func (q Store) scanQuestSidCounts(ctx context.Context, tblName string) ([]sidRowCount, *errs.Error) {
	sidRows, err_ := q.DB.Query(ctx, fmt.Sprintf("SELECT %s, count(*) FROM %s GROUP BY %s", storage.QuoteIdent("sid"), storage.QuoteIdent(tblName), storage.QuoteIdent("sid")))
	if err_ != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	var counts []sidRowCount
	for sidRows.Next() {
		var item sidRowCount
		if err_ = sidRows.Scan(&item.sid, &item.count); err_ != nil {
			sidRows.Close()
			return nil, storage.NewDbErr(core.ErrDbReadFail, err_)
		}
		counts = append(counts, item)
	}
	sidRows.Close()
	if err_ = sidRows.Err(); err_ != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	return counts, nil
}

// questTableRewrite is one verified rewrite of a bar table: the rows selected by predicate are copied to a
// temporary table, the copy is checked against the source snapshot and only then swapped in for the table.
type questTableRewrite struct {
	table, partBy, predicate string
	sourceTxn                int64
	// keepCounts, when checked, must equal the per-sid counts of the snapshot: the source changed otherwise.
	keepCounts map[int32]int64
	checkKeep  bool
}

// rewriteQuestKlineTable runs a questTableRewrite. Nothing is swapped before the temporary table reproduced the
// snapshot of the kept rows (WAL visibility waited for), and any failure before the swap drops the temporary table
// only, never the source.
func (q Store) rewriteQuestKlineTable(ctx context.Context, rw questTableRewrite) *errs.Error {
	tblName := rw.table
	tmpTbl := storage.CompactTempTableName(tblName)
	backupTbl := storage.CompactBackupTableName(tblName)
	expected, snapshotErr := qdbx.CaptureTableSnapshot(ctx, q.DB, tblName, "sid", rw.predicate)
	if snapshotErr != nil {
		return storage.NewDbErr(core.ErrDbReadFail, snapshotErr)
	}
	if rw.checkKeep && !qdbx.EqualCounts(expected.Counts, rw.keepCounts) {
		return errs.NewMsg(core.ErrDbReadFail, "kline rewrite source changed before CTAS: table=%s got=%v want=%v", tblName, expected.Counts, rw.keepCounts)
	}
	if err_ := verifyQuestRewriteSourceStable(ctx, q.Queries, tblName, rw.sourceTxn); err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	createSQL, buildErr := buildQuestKlineRewriteSQLChecked(tmpTbl, tblName, rw.predicate, rw.partBy, expected.Columns)
	if buildErr != nil {
		return storage.NewDbErr(core.ErrDbReadFail, buildErr)
	}
	if _, err_ := q.DB.Exec(ctx, createSQL); err_ != nil {
		return storage.NewDbErr(core.ErrDbExecFail, qdbx.CleanupFailure(ctx, q.DB, tmpTbl, fmt.Errorf("create kline rewrite table: %w", err_)))
	}
	if _, err_ := q.Store.WaitCompactVisibleCount(ctx, q.DB, tmpTbl, questRewriteSnapshotRowCount(expected.Counts)); err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, qdbx.CleanupFailure(ctx, q.DB, tmpTbl, err_))
	}
	if verifyErr := q.VerifyQuestRewriteTableSnapshot(ctx, tmpTbl, "sid", "", expected); verifyErr != nil {
		cause := fmt.Errorf("verify kline rewrite table: %s", verifyErr.Short())
		return storage.NewDbErr(core.ErrDbReadFail, qdbx.CleanupFailure(ctx, q.DB, tmpTbl, cause))
	}
	return q.ReplaceVerifiedQuestTable(ctx, tblName, tmpTbl, backupTbl, "sid", rw.predicate, expected)
}

func (q Store) delBarTableSidsQuest(ctx context.Context, fam *orm.BarFamily, timeFrame string, delSids map[int32]bool) *errs.Error {
	tblName := fam.Table(timeFrame)

	part, partErr := fam.Partition(timeFrame)
	if partErr != nil {
		return errs.NewMsg(core.ErrInvalidTF, "unsupported tf for rewrite: %s", timeFrame)
	}
	partBy := strings.ToLower(part.Quest)
	unlock, acquired, lockErr := q.TableWriteLock(tblName)
	if lockErr != nil {
		return storage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	if !acquired {
		return errs.NewMsg(core.ErrRunTime, "kline table %s is in use by another process", tblName)
	}
	defer unlock()
	sourceTxn, err_ := q.Store.WaitForCompactWalApplied(ctx, q.DB, tblName)
	if err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}

	// 1. One scan yields every sid with its row count.
	counts, scanErr := q.scanQuestSidCounts(ctx, tblName)
	if scanErr != nil {
		return scanErr
	}
	if err_ = verifyQuestRewriteSourceStable(ctx, q.Queries, tblName, sourceTxn); err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	plan := planBarDelete(counts, delSids)

	switch plan.action {
	case barDeleteNone:
		return nil
	case barDeleteTruncate:
		// 2. No sid stays: DROP+RECREATE (QuestDB WAL tables do not support TRUNCATE).
		log.Info("DelKLines: no valid sids, truncating table",
			zap.String("tf", timeFrame), zap.Int64("total", plan.total))
		if err := q.rewriteQuestKlineTable(ctx, questTableRewrite{table: tblName, partBy: partBy, predicate: "1=0", sourceTxn: sourceTxn}); err != nil {
			return err
		}
		log.Info("DelKLines: table truncated", zap.String("tf", timeFrame))
		return nil
	}

	// 3. Estimate the rewrite time (QuestDB copies about a million rows per second).
	log.Info("DelKLines: rewriting table, please wait...",
		zap.String("tf", timeFrame), zap.Int64("total", plan.total),
		zap.Int64("keep", plan.keep), zap.Int64("remove", plan.remove),
		zap.String("deleteRatio", fmt.Sprintf("%.1f%%", plan.ratio*100)),
		zap.Int("est_secs", int(plan.estSecs)))

	// 4. Create and verify the new table, back up the old one, activate and re-verify the new one, drop the backup.
	if err := q.rewriteQuestKlineTable(ctx, questTableRewrite{table: tblName, partBy: partBy, predicate: plan.predicate,
		sourceTxn: sourceTxn, keepCounts: plan.keepCounts, checkKeep: true}); err != nil {
		return err
	}
	log.Info("DelKLines: table rewrite done",
		zap.String("tf", timeFrame), zap.Int64("kept", plan.keep))
	return nil
}

func buildQuestKlineRewriteSQLChecked(tmpTable, sourceTable, predicate, partitionBy string, columns []qdbx.Column) (string, error) {
	return qdbx.BuildRewriteSQL(tmpTable, sourceTable, predicate, partitionBy, "ts", columns)
}

func mapToItems[T any](rows pgx.Rows, err_ error, assign func() (T, []any)) ([]T, error) {
	if err_ != nil {
		return nil, err_
	}
	defer rows.Close()
	items := make([]T, 0)
	for rows.Next() {
		i, fields := assign()
		if err := rows.Scan(fields...); err != nil {
			return nil, err
		}
		items = append(items, i)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

// fixKInfoZerosFor is FixKInfoZeros limited to the sids of only (nil = every stored sid).
func (q Store) fixKInfoZerosFor(ctx context.Context, only map[int32]bool) *errs.Error {
	unlock, lockErr := q.SeriesBackend().SRangeLock(ctx, q.Queries)
	if lockErr != nil {
		return storage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	locked := true
	defer func() {
		if locked {
			unlock()
		}
	}()
	rows, err_ := q.DB.Query(ctx, q.SeriesBackend().ZeroSRangesSQL())
	if err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	defer rows.Close()

	tfGroups := make(map[string]map[int32]bool)
	for rows.Next() {
		var sid int32
		var tbl, tf string
		if err_ := rows.Scan(&sid, &tbl, &tf); err_ != nil {
			return storage.NewDbErr(core.ErrDbReadFail, err_)
		}
		if _, tblTF, isBar := orm.ParseBarTable(tbl); !isBar || tblTF != tf {
			continue
		}
		if only != nil && !only[sid] {
			continue
		}
		if tfGroups[tf] == nil {
			tfGroups[tf] = make(map[int32]bool)
		}
		tfGroups[tf][sid] = true
	}
	if err_ := rows.Err(); err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	if locked {
		unlock()
		locked = false
	}
	if len(tfGroups) == 0 {
		return nil
	}

	var totalFixed int
	for tf, sids := range tfGroups {
		log.Info("fixing sranges zeros", zap.String("timeframe", tf), zap.Int("count", len(sids)))
		ranges, err := q.CalcKLineRanges(ctx, tf, sids)
		if err != nil {
			return err
		}
		for sid, r := range ranges {
			start, stop := r[0], r[1]
			if start <= 0 || stop <= start {
				continue
			}
			if err := q.DelKInfo(ctx, sid, tf); err != nil {
				return err
			}
			if err := q.updateKLineRange(ctx, sid, tf, start, stop); err != nil {
				return err
			}
			totalFixed++
		}
	}
	log.Info("fixed sranges zeros complete", zap.Int("total", totalFixed), zap.Int("timeframes", len(tfGroups)))
	return nil
}

// KlineSyncOptions selects what SyncKlineTFsWithDeps synchronizes: Pairs restricts it to the named symbols
// (empty = every symbol, which needs Force or the deps' ConfirmAll).
type KlineSyncOptions struct {
	Pairs []string
	Force bool
}

// AdjFactorOptions are the inputs of an adjustment-factor calculation: OutPath is the output directory.
type AdjFactorOptions = orm.AdjFactorOptions

// SyncKlineTFsWithDeps synchronizes kline timeframe metadata using only the
// supplied runtime resources.
func SyncKlineTFsWithDeps(opts KlineSyncOptions, deps KlineSyncDeps, pb *cliui.StagedPrg) *errs.Error {
	ctx := deps.Context
	if err := ctx.Err(); err != nil {
		return errs.New(errs.CodeRunTime, err)
	}
	pairs := make(map[string]bool, len(opts.Pairs))
	for _, pair := range opts.Pairs {
		pairs[pair] = true
	}
	if len(pairs) == 0 && !opts.Force {
		if deps.ConfirmAll == nil {
			return errs.NewMsg(core.ErrBadConfig, "kline sync confirmation is required for all symbols")
		}
		confirmed, err := deps.ConfirmAll(ctx)
		if err != nil {
			return errs.New(errs.CodeRunTime, err)
		}
		if !confirmed {
			return nil
		}
	}
	symbols := deps.Symbols
	if len(pairs) > 0 {
		symbols = make([]*orm.Instrument, 0, len(deps.Symbols))
		for _, item := range deps.Symbols {
			if item != nil && pairs[item.Symbol] {
				symbols = append(symbols, item)
			}
		}
		if len(symbols) == 0 {
			return nil
		}
	} else if deps.Scoped && len(symbols) == 0 {
		return nil
	}
	if deps.Queries == nil {
		return errs.NewMsg(core.ErrBadConfig, "kline sync queries are required")
	}
	if deps.ExchangeFactory == nil {
		return errs.NewMsg(core.ErrBadConfig, "kline sync exchange factory is required")
	}
	logger := deps.Logger
	if logger == nil {
		logger = zap.NewNop()
	}
	logger.Info("run kline data sync")

	exchanges, err := prepareKlineSyncExchanges(ctx, ormCatalog.On(deps.Queries).CatalogState(), symbols, deps.ExchangeFactory)
	if err != nil {
		return err
	}
	var onlySids map[int32]bool
	if deps.Scoped {
		onlySids = make(map[int32]bool, len(symbols))
		for _, item := range symbols {
			onlySids[item.ID] = true
		}
	}
	if err := On(deps.Queries).fixKInfoZerosFor(ctx, onlySids); err != nil {
		return err
	}
	if pb != nil {
		pb.SetProgress("fixKInfoZeros", 1)
	}
	sidMap := make(map[int32]bool, len(symbols))
	if len(pairs) > 0 || deps.Scoped {
		for _, item := range symbols {
			sidMap[item.ID] = true
		}
	}
	return syncKlineInfosWithExchanges(ctx, deps.Queries, sidMap, func(done int, total int) {
		if pb != nil {
			pb.SetProgress("syncTfRanges", float64(done)/float64(total))
		}
	}, exchanges)
}

// prepareKlineSyncExchanges resolves the venue each instrument's bars are synchronized with, by sid. The data
// venue of the instrument's market is used when the catalog has markets bound; otherwise the factory is asked
// once per stored (scope, market type) identity.
func prepareKlineSyncExchanges(ctx context.Context, catalog *ormCatalog.Catalog, symbols []*orm.Instrument, factory KlineExchangeFactory) (map[int32]banexg.Venue, *errs.Error) {
	exchanges := make(map[int32]banexg.Venue, len(symbols))
	made := make(map[string]banexg.Venue)
	for _, item := range symbols {
		if item == nil {
			continue
		}
		if market := catalog.MarketOf(item); market != nil && market.DataExchange() != nil {
			exchanges[item.ID] = market.DataExchange()
			continue
		}
		// The factory contract is (scope, banexg market type): the session type of the instrument's contract form.
		marketType := exgmarket.MarketTypeOf(item.Kind, item.Inverse)
		key := item.Scope + ":" + marketType
		exchange, ok := made[key]
		if !ok {
			var err *errs.Error
			exchange, err = factory(ctx, item.Scope, marketType)
			if err != nil {
				return nil, err
			}
			if exchange == nil {
				return nil, errs.NewMsg(core.ErrExgNotInit, "exchange factory returned nil for %s", key)
			}
			made[key] = exchange
		}
		exchanges[item.ID] = exchange
	}
	return exchanges, nil
}

func syncKlineInfosWithExchanges(ctx context.Context, sess *storage.Queries, sids map[int32]bool, prg cliui.PrgCB, exchanges map[int32]banexg.Venue) *errs.Error {
	// Build sid filter for GetKlineRanges (sranges-based, avoids soft-deleted data in QuestDB).
	sidFilter := make([]int32, 0, len(sids))
	for sid := range sids {
		sidFilter = append(sidFilter, sid)
	}
	calcs := make(map[string]map[int32][2]int64)
	for _, agg := range orm.AggList {
		calcs[agg.TimeFrame] = On(sess).GetKlineRanges(ctx, sidFilter, agg.TimeFrame)
	}
	// Decide which sids to process.
	sidList := make([]int32, 0)
	if len(sids) > 0 {
		for sid := range sids {
			sidList = append(sidList, sid)
		}
	} else {
		seen := make(map[int32]bool)
		for _, m := range calcs {
			for sid := range m {
				if seen[sid] {
					continue
				}
				seen[sid] = true
				// Skip sids not in exsymbol to avoid reviving soft-deleted data
				if sess.SymbolByID(sid) == nil {
					continue
				}
				sidList = append(sidList, sid)
			}
		}
	}
	sort.Slice(sidList, func(i, j int) bool { return sidList[i] < sidList[j] })

	pgTotal := max(1, len(sidList)*len(orm.AggList))
	pBar := cliui.NewPrgBar(pgTotal, "sync tf")
	if prg != nil {
		pBar.PrgCbs = append(pBar.PrgCbs, prg)
	}
	defer pBar.Close()

	return colls.ParallelRun(sidList, 20, func(_ int, sid int32) *errs.Error {
		sess2, conn, err := sess.Store.Conn(ctx)
		if err != nil {
			return err
		}
		defer conn.Release()
		if len(exchanges) > 0 {
			exs := sess.SymbolByID(sid)
			if exs == nil {
				return errs.NewMsg(core.ErrInvalidSymbol, "kline sync symbol %d is not in the supplied catalog", sid)
			}
			exchange := exchanges[sid]
			if exchange == nil {
				return errs.NewMsg(core.ErrExgNotInit, "kline sync venue of %s is not initialized", exs.Key())
			}
			sess2 = sess2.WithExchange(exchange)
		} else if sess.Exchange != nil {
			sess2 = sess2.WithExchange(sess.Exchange)
		}
		if ormCatalog.On(sess).CatalogState() != nil {
			sess2 = ormCatalog.On(sess2).WithSeriesCatalog(ormCatalog.On(sess).CatalogState())
		}
		if sess.Options != nil {
			sess2 = sess2.WithKlineRuntimeOptions(*sess.Options)
		}
		err = On(sess2).syncKlineSid(ctx, sid, calcs)
		pBar.Add(len(orm.AggList))
		return err
	})
}

func (q Store) syncKlineSid(ctx context.Context, sid int32, calcs map[string]map[int32][2]int64) *errs.Error {
	delistMS, delistErr := q.SeriesBackend().DelistMS(ctx, q.Queries, sid, q.SymbolByID(sid))
	if delistErr != nil {
		return delistErr
	}
	cal := ormCatalog.On(q.Queries).CalendarOf(q.SymbolByID(sid))
	tfRanges := make(map[string][2]int64)
	for _, agg := range orm.AggList {
		rg, ok := calcs[agg.TimeFrame][sid]
		if !ok || rg[0] == 0 || rg[1] == 0 {
			// sranges may be corrupted; fall back to querying the actual kline table.
			minT, maxT, err := q.GetKLineTimeRange(ctx, sid, agg.TimeFrame)
			if err != nil {
				return err
			}
			if minT == 0 || maxT == 0 {
				if err := q.DelKInfo(ctx, sid, agg.TimeFrame); err != nil {
					return err
				}
				continue
			}
			// maxT is the last bar's open time; stop_ms convention requires adding one tfMSecs.
			tfMSecs := int64(utils2.TFToSecs(agg.TimeFrame) * 1000)
			rg = [2]int64{minT, cal.Bind(tfMSecs).Next(maxT)}
		}
		newStart, newEnd := rg[0], rg[1]
		tfRanges[agg.TimeFrame] = rg
		if err := q.UpdateKHoles(ctx, sid, agg.TimeFrame, newStart, newEnd, false); err != nil {
			return err
		}
	}
	// Attempt to aggregate updates from subintervals.
	for _, agg := range orm.AggList[1:] {
		aggFrom := agg.AggSource(cal)
		if aggFrom == "" {
			continue
		}
		subRange, ok := tfRanges[aggFrom]
		if !ok {
			continue
		}
		subStart, subEnd := subRange[0], subRange[1]
		var curStart, curEnd int64
		if curRange, ok := tfRanges[agg.TimeFrame]; ok {
			curStart, curEnd = curRange[0], curRange[1]
		}
		if curStart == 0 || curEnd == 0 {
			if err := q.refreshAgg(ctx, agg, sid, subStart, subEnd, "", false); err != nil {
				return err
			}
			// the timeframes aggregated from this one must see what was just built
			tfRanges[agg.TimeFrame] = subRange
			continue
		}
		tfMSecs := int64(utils2.TFToSecs(agg.TimeFrame) * 1000)
		subAlignStart := cal.Bind(tfMSecs).Align(subStart)
		subAlignEnd := cal.Bind(tfMSecs).Align(subEnd)
		subAggregateEnd := subAlignEnd
		if cal.Full() {
			subAggregateEnd = aggregateEndForTerminalDelist(subEnd, subAlignEnd, delistMS, tfMSecs)
		}
		if subAlignStart < curStart {
			if err := q.refreshAgg(ctx, agg, sid, subStart, min(subEnd, curStart), "", false); err != nil {
				return err
			}
		}
		if subAggregateEnd > curEnd {
			if err := q.refreshAgg(ctx, agg, sid, max(curEnd, subStart), subEnd, "", false); err != nil {
				return err
			}
		}
		tfRanges[agg.TimeFrame] = [2]int64{min(curStart, subStart), max(curEnd, subEnd)}
	}
	return nil
}

// recoverPendingIns re-derives the range metadata of an interrupted insert job of instrument exs (nil: looked up
// in the catalog of q) from the rows that were stored. Only the runs of consecutive stored bars are recorded as
// covered; a part the interrupted insert never stored stays unrecorded, so a later download fetches it (nothing is
// recorded when no row was stored). On QuestDB the rows are first awaited: every earlier write of the bar table
// must be applied (AwaitTableWal) before the stored rows are read as the whole truth. keep reports a job that must
// stay for the next recovery pass (rows not yet visible, unknown instrument). The caller holds the insert
// ownership of the job (RecoverOrphanIns).
func (q Store) recoverPendingIns(ctx context.Context, i *orm.InsKline, exs *orm.Instrument) (keep bool, err *errs.Error) {
	if i.StartMs <= 0 || i.StopMs <= i.StartMs {
		return false, nil
	}
	if exs == nil {
		exs = q.SymbolByID(i.Sid)
	}
	if exs == nil {
		log.Warn("pending insert symbol is unavailable; keep job", zap.Int32("sid", i.Sid))
		return true, nil
	}
	table := exs.BarTable(i.Timeframe)
	if waitErr := q.SeriesBackend().AwaitTableWal(ctx, q.Queries, table,
		fmt.Sprintf("pending insert sid=%d tf=%s", i.Sid, i.Timeframe)); waitErr != nil {
		if !storage.IsNotVisible(waitErr) {
			return false, storage.NewDbErr(core.ErrDbReadFail, waitErr)
		}
		// QuestDB WAL visibility can lag without indicating a database failure: keep the marker for the
		// next recovery pass instead of concluding from a partial read.
		log.Warn("pending insert rows still not visible; keep job for next recovery",
			zap.Int32("sid", i.Sid), zap.String("tf", i.Timeframe),
			zap.Int64("job_start", i.StartMs), zap.Int64("job_stop", i.StopMs), zap.Error(waitErr))
		return true, nil
	}
	times, readErr := q.GetKLineTimes(ctx, i.Sid, i.Timeframe, i.StartMs, i.StopMs)
	if readErr != nil {
		return false, readErr
	}
	if len(times) == 0 {
		return false, nil
	}
	tfMS := int64(utils2.TFToSecs(i.Timeframe) * 1000)
	cal := ormCatalog.On(q.Queries).CalendarOf(exs)
	lo, hi := times[0], cal.Bind(tfMS).Next(times[len(times)-1])
	holes := orm.BarHoles(cal, times, tfMS, lo, hi)
	for _, run := range orm.SubtractMSRanges(orm.MSRange{Start: lo, Stop: hi}, holes) {
		if err := q.updateKLineRange(ctx, i.Sid, i.Timeframe, run.Start, run.Stop); err != nil {
			return false, err
		}
	}
	if err := q.UpdateBigHyper(ctx, exs, i.Timeframe, lo, hi); err != nil {
		return false, err
	}
	// The interrupted job may have recorded its whole span as covered before it could record the holes in it:
	// take a long one back, after the coarser bars were built as the download builds them.
	for _, hole := range holes {
		if IsQuietGap(cal, tfMS, hole.Start, hole.Stop) {
			continue
		}
		if err_ := q.UpdateSRanges(ctx, i.Sid, table, i.Timeframe, hole.Start, hole.Stop, false); err_ != nil {
			return false, storage.NewDbErr(core.ErrDbExecFail, err_)
		}
	}
	return false, nil
}

// OrphanOutcome is the result of RecoverOrphanIns.
type OrphanOutcome int

const (
	// OrphanNone: no pending-insert marker of the series exists.
	OrphanNone OrphanOutcome = iota
	// OrphanBusy: the insert ownership is held (by this or another process), so the marker is not orphaned or is
	// being recovered by someone else; it is left untouched.
	OrphanBusy
	// OrphanRecovered: the marker was orphaned; its range metadata was re-derived from the stored rows and the
	// marker deleted.
	OrphanRecovered
	// OrphanKept: the marker was orphaned but its rows are not yet visible (QuestDB WAL) or its instrument is
	// unknown; it stays for the next recovery pass.
	OrphanKept
)

// RecoverOrphanIns recovers the pending-insert marker of (sid, tf) whose owner exited. It first takes the insert
// ownership of the series (the in-process claim and the cross-process file lock that a live owner holds for the
// whole job), so a marker of a live owner is never touched and of several concurrent recoverers exactly one
// proceeds (the others see OrphanBusy). exs is the instrument of sid, nil to look it up in the catalog of the
// handle. The marker is deleted only after the backend re-derived the range metadata (RecoverPendingIns, which
// on QuestDB waits for the rows to be visible); a visibility timeout returns OrphanKept and keeps the marker.
func (q Store) RecoverOrphanIns(ctx context.Context, sid int32, tf string, exs *orm.Instrument) (OrphanOutcome, *errs.Error) {
	key := q.insertLockKey(sid, tf)
	ts, held, claimErr := q.insLocks().claim(key, func() (time.Time, error) {
		return q.SeriesBackend().InsKlineVersion(ctx, q.Queries)
	})
	if claimErr != nil {
		return OrphanNone, storage.NewDbErr(core.ErrDbExecFail, claimErr)
	}
	if !held {
		return OrphanBusy, nil
	}
	acquired, lockErr := q.AcquireInsertFileLock(q.InsertLockRoot(), sid, tf, ts)
	if lockErr != nil || !acquired {
		q.insLocks().release(key)
		if lockErr != nil {
			return OrphanNone, storage.NewDbErr(core.ErrDbExecFail, lockErr)
		}
		return OrphanBusy, nil
	}
	// the ownership is ours from here: it ends with the marker's deletion (DelInsKline) or release
	job, getErr := q.GetInsKline(ctx, sid, tf)
	if getErr != nil || job == nil {
		_ = q.ReleaseInsertOwnership(sid, tf, ts)
		if getErr != nil {
			return OrphanNone, storage.NewDbErr(core.ErrDbReadFail, getErr)
		}
		return OrphanNone, nil
	}
	if job.StartMs > 0 && job.StopMs > 0 {
		keep, recoverErr := q.recoverPendingIns(ctx, job, exs)
		if recoverErr != nil {
			_ = q.ReleaseInsertOwnership(sid, tf, ts)
			return OrphanNone, recoverErr
		}
		if keep {
			_ = q.ReleaseInsertOwnership(sid, tf, ts)
			return OrphanKept, nil
		}
	}
	if delErr := q.DelInsKline(ctx, sid, tf, ts); delErr != nil {
		return OrphanNone, storage.NewDbErr(core.ErrDbExecFail, delErr)
	}
	return OrphanRecovered, nil
}

/*
UpdatePendingIns
Recovers the unfinished insertion tasks whose owner exited (RecoverOrphanIns), called when the robot starts.
Jobs of a live owner stay; a job whose rows are not yet visible stays for the next pass.
恢复所有者已退出的未完成插入任务，在机器人启动时调用。
*/
func (q Store) UpdatePendingIns(ctx context.Context) *errs.Error {
	items, err_ := q.GetAllInsKlines(ctx)
	if err_ != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err_)
	}
	if len(items) == 0 {
		return nil
	}
	log.Info("Updating pending insert jobs", zap.Int("num", len(items)))
	for _, i := range items {
		outcome, err := q.RecoverOrphanIns(ctx, i.Sid, i.Timeframe, nil)
		if err != nil {
			return err
		}
		switch outcome {
		case OrphanBusy:
			log.Debug("pending insert still owned by active process", zap.Int32("sid", i.Sid),
				zap.String("tf", i.Timeframe))
		case OrphanKept:
			log.Warn("pending insert kept for the next recovery pass", zap.Int32("sid", i.Sid),
				zap.String("tf", i.Timeframe))
		}
	}
	return nil
}

func GetKlineAggs() []*orm.KlineAgg {
	return orm.AggList
}

/*
CalcAdjFactors calculates the roll table of continuous series through an adapter-owned capability. The released
banexg version has no such capability, so callers must provide the calculation explicitly until their adapter
supplies it.

A calculator writes its result with (*Queries).AddAdjFactors: one point per roll with sub_id = the contract
trading from start_ms, share 1, and factor = the CUMULATIVE backward factor F (AdjPoint.Factor), 1 for the first
contract. At a roll from an old to a new contract F is multiplied by (close of the old contract / close of the
new contract) on the roll day. A calculator that still computes the former ratio between adjacent segments,
f_i = new close / old close, converts it with CumulativeRollFactors: F_i = F_(i-1) / f_i.
*/
type AdjFactorCalculator func(AdjFactorOptions) *errs.Error

type adjFactorCapability interface {
	CalcAdjFactors(AdjFactorOptions) *errs.Error
}

// CalcAdjFactorsWithExchange runs an adapter-provided calculator without
// consulting a default exchange.
func CalcAdjFactorsWithExchange(opts AdjFactorOptions, exchange banexg.Venue, calculators ...AdjFactorCalculator) *errs.Error {
	if opts.OutPath == "" {
		return errs.NewMsg(errs.CodeParamRequired, "--out is required")
	}
	if len(calculators) > 1 {
		return errs.NewMsg(errs.CodeParamInvalid, "only one adjustment-factor calculator is allowed")
	}
	if len(calculators) == 1 {
		if calculators[0] == nil {
			return errs.NewMsg(errs.CodeParamInvalid, "adjustment-factor calculator is nil")
		}
		return calculators[0](opts)
	}
	if exchange == nil {
		return errs.NewMsg(core.ErrExgNotInit, "exchange is required")
	}
	if capability, ok := exgvenue.Capability[adjFactorCapability](exchange); ok && capability != nil {
		return capability.CalcAdjFactors(opts)
	}
	exchangeID := "unknown"
	if info := exchange.Info(); info != nil && info.ID != "" {
		exchangeID = info.ID
	}
	return errs.NewMsg(errs.CodeNotSupport,
		"exchange %s does not provide adjustment-factor calculation; pass an explicit calculator or use an adapter with CalcAdjFactors capability",
		exchangeID)
}
