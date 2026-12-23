package series

import (
	"context"
	"fmt"
	"math"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/market/calendar"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"

	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

const barEnrichGapPrefix = "bar_enrich:"

// barEnrichGapTable is the sranges table key of the gaps of one enrichment kind.
func BarEnrichGapTable(kind string) string {
	return barEnrichGapPrefix + kind
}

// storedBarTimeFrame is the stored timeframe the bars of timeFrame are read from ("" when there is none).
func storedBarTimeFrame(timeFrame string) string {
	if orm.IsAggTimeframe(timeFrame) {
		return timeFrame
	}
	sub, _ := orm.GetSubTf(timeFrame)
	return sub
}

// BarEnrichGapsOf returns the ranges [Start, Stop) of the instrument's bars of timeFrame that were stored
// without the columns of one enrichment kind (BarEnrich*) and are still waiting for a retry. timeFrame may be
// an aggregated timeframe: the gaps of the stored timeframe it is read from are returned.
func (q Store) BarEnrichGapsOf(ctx context.Context, sid int32, timeFrame, kind string) ([]orm.MSRange, *errs.Error) {
	stored := storedBarTimeFrame(timeFrame)
	if stored == "" || kind == "" {
		return nil, nil
	}
	gaps, err := q.GetCoveredRanges(ctx, sid, BarEnrichGapTable(kind), stored, 0, math.MaxInt64)
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return gaps, nil
}

// BarEnrichGaps is BarEnrichGapsOf for every enrichment kind of the instrument's bar family, merged: inside the
// returned ranges a NULL fed column (limit_up, pre_settle, ...) means "not fetched yet", never "none".
func (q Store) BarEnrichGaps(ctx context.Context, sid int32, timeFrame string) ([]orm.MSRange, *errs.Error) {
	var all []orm.MSRange
	for _, kind := range q.BarFamilyOf(sid).EnrichKinds() {
		gaps, err := q.BarEnrichGapsOf(ctx, sid, timeFrame, kind)
		if err != nil {
			return nil, err
		}
		all = append(all, gaps...)
	}
	return orm.MergeMSRanges(all), nil
}

// HasBarEnrichGap reports whether any stored timeframe of the instrument has bars waiting for the enrichment
// of kind ("" = any kind of its family): one read for an instrument without gaps, none for an instrument whose
// family has no fed columns.
func (q Store) HasBarEnrichGap(ctx context.Context, ins *orm.Instrument, kind string) (bool, *errs.Error) {
	if ins == nil {
		return false, nil
	}
	for _, k := range ins.BarFamily().EnrichKinds() {
		if kind != "" && kind != k {
			continue
		}
		tfs, err := q.BarEnrichGapTimeframes(ctx, ins.ID, k)
		if err != nil {
			return false, err
		}
		for _, tf := range tfs {
			gaps, err := q.BarEnrichGapsOf(ctx, ins.ID, tf, k)
			if err != nil {
				return false, err
			}
			if len(gaps) > 0 {
				return true, nil
			}
		}
	}
	return false, nil
}

// recordBarEnrichGap marks the bars of [startMS, stopMS) as stored without the columns of kind. On QuestDB the
// record is also held by the in-process sranges overlay, so this process reads it at once; other readers see it
// when the WAL is applied (confirmBarEnrichGap).
func (q Store) RecordBarEnrichGap(ctx context.Context, sid int32, timeFrame, kind string, startMS, stopMS int64) *errs.Error {
	if startMS >= stopMS {
		return nil
	}
	if err := q.UpdateSRanges(ctx, sid, BarEnrichGapTable(kind), timeFrame, startMS, stopMS, true); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// clearBarEnrichGap marks [startMS, stopMS) as filled. The caller has verified the stored columns first.
func (q Store) clearBarEnrichGap(ctx context.Context, sid int32, timeFrame, kind string, startMS, stopMS int64) *errs.Error {
	if startMS >= stopMS {
		return nil
	}
	if err := q.UpdateSRanges(ctx, sid, BarEnrichGapTable(kind), timeFrame, startMS, stopMS, false); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// questBarEnrichGapState reads the PERSISTED gap records (not the in-process overlay) of [startMS, stopMS) and
// reports whether the whole range is a pending gap (pending) and whether none of it is (clear).
func QuestBarEnrichGapState(ctx context.Context, q *storage.Queries, sid int32, timeFrame, kind string, startMS, stopMS int64) (pending, clear bool, err error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		return false, false, lockErr
	}
	defer unlock()
	spans, err := On(q).loadSRangesSpansFromDB(ctx, sid, BarEnrichGapTable(kind), timeFrame, startMS, stopMS)
	if err != nil {
		return false, false, err
	}
	covered := make([]orm.MSRange, 0, len(spans))
	for _, span := range spans {
		if span.HasData && span.StopMs > span.StartMs {
			covered = append(covered, orm.MSRange{Start: span.StartMs, Stop: span.StopMs})
		}
	}
	covered = orm.MergeMSRanges(covered)
	return len(orm.SubtractMSRanges(orm.MSRange{Start: startMS, Stop: stopMS}, covered)) == 0, len(covered) == 0, nil
}

// confirmBarEnrichGap waits until QuestDB's persisted sranges show the gap state the caller just wrote for
// [startMS, stopMS): pending (the gap was recorded) or cleared. A timeout is reported and changes nothing: the
// written record stays, and a gap is never dropped or re-created because one read did not show it yet.
// TimescaleDB writes are visible at commit, so there is nothing to wait for.
func confirmBarEnrichGap(ctx context.Context, q *storage.Queries, sid int32, timeFrame, kind string, startMS, stopMS int64, pending bool) *errs.Error {
	return On(q).SeriesBackend().ConfirmBarEnrichGap(ctx, q, sid, timeFrame, kind, startMS, stopMS, pending)
}

func confirmBarEnrichGapQuest(ctx context.Context, q *storage.Queries, sid int32, timeFrame, kind string, startMS, stopMS int64, pending bool) *errs.Error {
	if startMS >= stopMS {
		return nil
	}
	ok, err := q.WaitGrace(ctx, func() (bool, error) {
		isPending, isClear, err := QuestBarEnrichGapState(ctx, q, sid, timeFrame, kind, startMS, stopMS)
		if err != nil {
			if storage.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		if pending {
			return isPending, nil
		}
		return isClear, nil
	})
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		return orm.NotVisibleTimeoutErr(
			"questdb bar enrichment gap not visible before timeout: sid=%d timeframe=%s kind=%s start=%d end=%d pending=%v",
			sid, timeFrame, kind, startMS, stopMS, pending)
	}
	return nil
}

// barEnrichHooks are the test seams of the bar enrichment.
type BarEnrichHooks struct {
	// Warn replaces the log of an enrichment problem.
	Warn func(msg string, fields ...zap.Field)
}

// warnBarEnrich logs an enrichment problem (barEnrichHooks.Warn replaces it in tests).
func WarnBarEnrich(s *storage.Storage, msg string, fields ...zap.Field) {
	if hook := storage.Attached[BarEnrichHooks](s).Warn; hook != nil {
		hook(msg, fields...)
		return
	}
	log.Warn(msg, fields...)
}

// barBatchEnricher is the enrichment of the bar batches of ONE download: it turns each batch into family rows,
// fills the fed columns and, when a reference request fails, records the batch as an enrichment gap before the
// caller stores the bars. The failure is logged once per download.
type barBatchEnricher struct {
	storage   *storage.Storage
	enricher  *BarEnricher
	exs       *orm.Instrument
	timeFrame string
	cal       *calendar.Calendar
	tfMS      int64
	// derived are the stored timeframes aggregated from the bars of this download.
	derived []*orm.KlineAgg
	// record writes the gap of one kind for the bars of timeFrame in [startMS, stopMS).
	record func(kind, timeFrame string, startMS, stopMS int64) *errs.Error
	// warned is set once the failure of this download was logged.
	warned bool
	// recorded is the hull of the gaps written per kind.
	recorded map[string]orm.MSRange
}

// rows returns the batch as family rows with the fed columns the venue served. A returned error means the gap
// could not be recorded: the batch must not be stored, because its bars would lack their marker.
func (b *barBatchEnricher) Rows(batch []*banexg.Kline) ([]*orm.DataSeries, *errs.Error) {
	rows := KLinesToSeries(b.exs, b.timeFrame, batch, nil, false, true)
	enrichErr := b.enricher.Enrich(rows)
	if enrichErr == nil || len(batch) == 0 {
		return rows, nil
	}
	kinds := b.enricher.FailedKinds()
	if !b.warned {
		b.warned = true
		WarnBarEnrich(b.storage, "bar enrichment fail, bars are stored without it and retried by the next download",
			zap.String("symbol", b.exs.Symbol), zap.Int32("sid", b.exs.ID), zap.String("tf", b.timeFrame),
			zap.Strings("kinds", kinds), zap.String("err", enrichErr.Short()))
	}
	first, last := batch[0].Time, batch[len(batch)-1].Time
	startMS, stopMS := min(first, last), b.cal.Bind(b.tfMS).Next(max(first, last))
	for _, kind := range kinds {
		if err := b.record(kind, b.timeFrame, startMS, stopMS); err != nil {
			return nil, err
		}
		for _, agg := range b.derived {
			// The aggregated bars that include a bar of the batch are built from NULL columns.
			aggStart := b.cal.Bind(agg.MSecs).Align(startMS)
			aggStop := b.cal.Bind(agg.MSecs).Next(b.cal.Bind(agg.MSecs).Align(max(first, last)))
			if err := b.record(kind, agg.TimeFrame, aggStart, aggStop); err != nil {
				return nil, err
			}
		}
		if b.recorded == nil {
			b.recorded = make(map[string]orm.MSRange, 2)
		}
		hull, ok := b.recorded[kind]
		if !ok {
			hull = orm.MSRange{Start: startMS, Stop: stopMS}
		}
		hull.Start, hull.Stop = min(hull.Start, startMS), max(hull.Stop, stopMS)
		b.recorded[kind] = hull
	}
	return rows, nil
}

// newBarBatchEnricher returns the batch enrichment of a download, nil when there is nothing to enrich.
func (q Store) NewBarBatchEnricher(ctx context.Context, exchange banexg.Venue, exs *orm.Instrument, timeFrame string, startMS, endMS int64, warned bool) *barBatchEnricher {
	cal := catalog.On(q.Queries).CalendarOf(exs)
	enricher := NewBarEnricher(exchange, exs, timeFrame, cal)
	if enricher == nil {
		return nil
	}
	enricher.SetRange(startMS, endMS)
	return &barBatchEnricher{
		storage: q.Store, enricher: enricher, exs: exs, timeFrame: timeFrame, cal: cal, tfMS: int64(utils2.TFToSecs(timeFrame)) * 1000,
		warned: warned, derived: derivedBarTimeframes(cal, timeFrame),
		record: func(kind, tf string, startMS, stopMS int64) *errs.Error {
			// Not cancelled with the download: the marker of bars about to be stored must not be lost to a cancel.
			return q.RecordBarEnrichGap(context.WithoutCancel(ctx), exs.ID, tf, kind, startMS, stopMS)
		},
	}
}

// derivedBarTimeframes lists the stored timeframes built by aggregation from the bars of timeFrame on cal,
// directly or through another aggregated timeframe.
func derivedBarTimeframes(cal *calendar.Calendar, timeFrame string) []*orm.KlineAgg {
	chain := map[string]bool{timeFrame: true}
	var out []*orm.KlineAgg
	for _, item := range orm.AggList {
		if chain[item.AggSource(cal)] {
			chain[item.TimeFrame] = true
			out = append(out, item)
		}
	}
	return out
}

// barEnrichGapTimeframes lists the stored timeframes of an instrument that have a recorded gap of kind: one
// read, plus the timeframes this process wrote and QuestDB may not show yet. The result may name a timeframe
// whose gaps are all filled; BarEnrichGapsOf is the precise answer.
func (q Store) BarEnrichGapTimeframes(ctx context.Context, sid int32, kind string) ([]string, *errs.Error) {
	table := BarEnrichGapTable(kind)
	sqlText := q.SeriesBackend().GapTimeframesSQL()
	unlock, lockErr := q.SeriesBackend().SRangeLock(ctx, q.Queries)
	if lockErr != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	seen := map[string]bool{}
	rows, err := q.DB.Query(ctx, sqlText, sid, table)
	if err == nil {
		for rows.Next() {
			var tf string
			if err = rows.Scan(&tf); err != nil {
				break
			}
			seen[tf] = true
		}
		rows.Close()
		if err == nil {
			err = rows.Err()
		}
	}
	unlock()
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	var out []string
	for _, tf := range orm.StoredKlineTimeframes() {
		if !seen[tf] {
			seen[tf] = q.SeriesBackend().SRangeWritten(q.Queries, sid, table, tf)
		}
		if seen[tf] {
			out = append(out, tf)
		}
	}
	return out, nil
}

// confirmBarEnrichGaps waits for the gaps a download recorded to be persisted-visible on QuestDB. Best effort:
// a timeout is logged, the records stay.
func (q Store) ConfirmBarEnrichGaps(ctx context.Context, b *barBatchEnricher) {
	q.SeriesBackend().ConfirmBarEnrichGaps(ctx, q.Queries, b)
}

func (q Store) confirmBarEnrichGapsQuest(ctx context.Context, b *barBatchEnricher) {
	if b == nil {
		return
	}
	for kind, hull := range b.recorded {
		// Batches in between may have been enriched: only the first recorded bar is certain to be pending.
		if err := confirmBarEnrichGap(ctx, q.Queries, b.exs.ID, b.timeFrame, kind, hull.Start, hull.Start+1, true); err != nil {
			WarnBarEnrich(q.Store, "bar enrichment gap is recorded but not visible yet", zap.String("symbol", b.exs.Symbol),
				zap.Int32("sid", b.exs.ID), zap.String("tf", b.timeFrame), zap.String("kind", kind), zap.String("err", err.Short()))
		}
	}
}

// delBarEnrichGaps drops the pending gaps of an instrument's timeframe (its bars were deleted).
func (q Store) DelBarEnrichGaps(ctx context.Context, exs *orm.Instrument, timeFrame string) *errs.Error {
	for _, kind := range exs.BarFamily().EnrichKinds() {
		gaps, err := q.BarEnrichGapsOf(ctx, exs.ID, timeFrame, kind)
		if err != nil {
			return err
		}
		for _, gap := range gaps {
			if err = q.clearBarEnrichGap(ctx, exs.ID, timeFrame, kind, gap.Start, gap.Stop); err != nil {
				return err
			}
		}
	}
	return nil
}

// barEnrichStore is the storage a gap retry works on: the gap records, the bar coverage and the bars of ONE
// instrument and stored timeframe.
type barEnrichStore interface {
	// gaps returns the pending gaps of a kind.
	gaps(ctx context.Context, kind string) ([]orm.MSRange, *errs.Error)
	// coverage returns the bar coverage records overlapping [startMS, stopMS) (has_data or known-empty).
	coverage(ctx context.Context, startMS, stopMS int64) ([]*orm.SRange, *errs.Error)
	// barTimes returns the start times of the stored bars of [startMS, stopMS), ascending, at most limit.
	barTimes(ctx context.Context, startMS, stopMS int64, limit int) ([]int64, *errs.Error)
	// writeColumns writes the values of fields onto the stored bars and returns nil only when they were read
	// back from the bar table.
	writeColumns(ctx context.Context, fields []*orm.BarField, rows []*orm.DataSeries) *errs.Error
	// clearGap marks [startMS, stopMS) of a kind as filled.
	clearGap(ctx context.Context, kind string, startMS, stopMS int64) *errs.Error
}

// queriesBarEnrichStore is the barEnrichStore of a database session.
type queriesBarEnrichStore struct {
	q         *storage.Queries
	exs       *orm.Instrument
	timeFrame string
}

func (s queriesBarEnrichStore) gaps(ctx context.Context, kind string) ([]orm.MSRange, *errs.Error) {
	return On(s.q).BarEnrichGapsOf(ctx, s.exs.ID, s.timeFrame, kind)
}

func (s queriesBarEnrichStore) coverage(ctx context.Context, startMS, stopMS int64) ([]*orm.SRange, *errs.Error) {
	spans, err := On(s.q).ListSRanges(ctx, s.exs.ID, s.exs.BarTable(s.timeFrame), s.timeFrame, startMS, stopMS)
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return spans, nil
}

func (s queriesBarEnrichStore) barTimes(ctx context.Context, startMS, stopMS int64, limit int) ([]int64, *errs.Error) {
	return On(s.q).barTimes(ctx, s.exs, s.timeFrame, startMS, stopMS, limit)
}

func (s queriesBarEnrichStore) writeColumns(ctx context.Context, fields []*orm.BarField, rows []*orm.DataSeries) *errs.Error {
	return On(s.q).updateBarColumns(ctx, s.exs, s.timeFrame, fields, rows)
}

// clearGap clears the gap and, on QuestDB, waits for the clear to be persisted-visible.
func (s queriesBarEnrichStore) clearGap(ctx context.Context, kind string, startMS, stopMS int64) *errs.Error {
	if err := On(s.q).clearBarEnrichGap(ctx, s.exs.ID, s.timeFrame, kind, startMS, stopMS); err != nil {
		return err
	}
	return confirmBarEnrichGap(ctx, s.q, s.exs.ID, s.timeFrame, kind, startMS, stopMS, false)
}

// RetryBarEnrichGaps fills the pending enrichment gaps of an instrument's stored timeframe from the venue's
// capabilities: the reference records of each gap are requested again, the fed columns are written onto the
// stored bars, read back, and only then is the gap cleared. It returns the number of bars whose gap was
// cleared. An error (a failed request, a write that did not become visible) leaves the remaining gaps pending
// for the next call; nothing is requested when there is no gap or the venue lacks the capability.
func RetryBarEnrichGaps(ctx context.Context, sess *storage.Queries, exchange banexg.Venue, exs *orm.Instrument, timeFrame string) (int, *errs.Error) {
	if sess == nil || exs == nil || exs.ID <= 0 || exchange == nil || !exs.BarFamily().NeedsEnrich() {
		return 0, nil
	}
	store := queriesBarEnrichStore{q: sess, exs: exs, timeFrame: timeFrame}
	return retryBarEnrichGaps(ctx, store, exchange, exs, timeFrame, catalog.On(sess).CalendarOf(exs), sess.Store.BarEnrichRetryPage())
}

func retryBarEnrichGaps(ctx context.Context, store barEnrichStore, exchange banexg.Venue, exs *orm.Instrument, timeFrame string, cal *calendar.Calendar, page int) (int, *errs.Error) {
	filled := 0
	tfMSecs := int64(utils2.TFToSecs(timeFrame)) * 1000
	for _, kind := range exs.BarFamily().EnrichKinds() {
		if NewBarEnricher(exchange, exs, timeFrame, cal).Only(kind) == nil {
			continue
		}
		gaps, err := store.gaps(ctx, kind)
		if err != nil {
			return filled, err
		}
		for _, gap := range gaps {
			spans, err := store.coverage(ctx, gap.Start, gap.Stop)
			if err != nil {
				return filled, err
			}
			for _, span := range spans {
				start, stop := max(span.StartMs, gap.Start), min(span.StopMs, gap.Stop)
				if start >= stop {
					continue
				}
				if !span.HasData {
					// The bar coverage records that this part holds no bars: nothing is waiting here.
					if err = store.clearGap(ctx, kind, start, stop); err != nil {
						return filled, err
					}
					continue
				}
				// A fresh enricher per range: a failure must not be remembered beyond this call.
				enricher := NewBarEnricher(exchange, exs, timeFrame, cal).Only(kind)
				num, err := retryBarEnrichSpan(ctx, store, enricher, exs, timeFrame, kind, start, stop, page)
				filled += num
				if err != nil {
					return filled, err
				}
			}
			// The gap may reach over a break or night up to the next expected bar, past the bar coverage: a part
			// outside the coverage where the calendar expects no bar has nothing waiting either. Every listed bar counts,
			// also on a calendar with unknown holidays (a missing day there may be a day not stored yet), and an
			// empty coverage read proves nothing.
			if len(spans) == 0 {
				continue
			}
			cursor := gap.Start
			for _, span := range append(spans, &orm.SRange{StartMs: gap.Stop, StopMs: gap.Stop}) {
				if stop := min(span.StartMs, gap.Stop); cursor < stop && cal.Bind(tfMSecs).Count(cursor, stop) == 0 {
					if err = store.clearGap(ctx, kind, cursor, stop); err != nil {
						return filled, err
					}
				}
				cursor = max(cursor, span.StopMs)
			}
		}
	}
	return filled, nil
}

// retryBarEnrichSpan fills one gap range that lies inside the bar coverage, page by page.
func retryBarEnrichSpan(ctx context.Context, store barEnrichStore, enricher *BarEnricher, exs *orm.Instrument, timeFrame, kind string, startMS, stopMS int64, page int) (int, *errs.Error) {
	enricher.SetRange(startMS, stopMS)
	fields := exs.BarFamily().EnrichFields(kind)
	filled := 0
	cursor := startMS
	for cursor < stopMS {
		if err := ctx.Err(); err != nil {
			return filled, errs.New(errs.CodeRunTime, err)
		}
		times, err := store.barTimes(ctx, cursor, stopMS, page)
		if err != nil {
			return filled, err
		}
		if len(times) == 0 {
			if cursor == startMS {
				// Covered but nothing readable: keep the gap, an empty read proves nothing.
				return filled, nil
			}
			// Every bar of the range was handled by the previous pages.
			return filled, store.clearGap(ctx, kind, cursor, stopMS)
		}
		rows := make([]*orm.DataSeries, len(times))
		for i, ts := range times {
			rows[i] = &orm.DataSeries{Sid: exs.ID, TimeMS: ts, TimeFrame: timeFrame, Values: make(map[string]any, len(fields))}
		}
		if err = enricher.Enrich(rows); err != nil {
			return filled, err
		}
		if err = store.writeColumns(ctx, fields, rows); err != nil {
			return filled, err
		}
		pageStop := stopMS
		if len(times) >= page {
			pageStop = times[len(times)-1] + 1
		}
		if err = store.clearGap(ctx, kind, cursor, pageStop); err != nil {
			return filled, err
		}
		filled += len(times)
		cursor = pageStop
	}
	return filled, nil
}

// barTimes returns the start times of the stored bars of [startMS, stopMS), ascending, at most limit.
func (q Store) barTimes(ctx context.Context, exs *orm.Instrument, timeFrame string, startMS, stopMS int64, limit int) ([]int64, *errs.Error) {
	table := exs.BarTable(timeFrame)
	unlock, lockErr := q.TableReadLock(ctx, table)
	if lockErr != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	sqlText, args := q.SeriesBackend().BarTimesSQL(storage.QuoteIdent(table), exs.ID, startMS, stopMS, limit)
	rows, err := q.DB.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var ts int64
		if err = rows.Scan(&ts); err != nil {
			return nil, storage.NewDbErr(core.ErrDbReadFail, err)
		}
		out = append(out, ts)
	}
	if err = rows.Err(); err != nil {
		return nil, storage.NewDbErr(core.ErrDbReadFail, err)
	}
	return out, nil
}

// barMaxTimeMS bounds a time argument sent to QuestDB as a timestamp (year 9999).
const barMaxTimeMS = int64(253402300799000)

// barColumnRun is a run of consecutive bars that get the same values for the same columns.
type barColumnRun struct {
	fromMS, toMS int64
	names        []string
	values       []any
}

// barColumnRuns groups rows (ascending) into runs of identical non-NULL values of fields. Bars without any
// value form no run: nothing is written for them, a stored value is never replaced by NULL.
func barColumnRuns(fields []*orm.BarField, rows []*orm.DataSeries) []barColumnRun {
	var runs []barColumnRun
	for _, row := range rows {
		if row == nil {
			continue
		}
		var names []string
		var values []any
		for _, field := range fields {
			if val, ok := row.Values[field.Name]; ok && val != nil {
				names = append(names, field.Name)
				values = append(values, val)
			}
		}
		if len(names) == 0 {
			continue
		}
		if n := len(runs); n > 0 && sameBarColumnValues(&runs[n-1], names, values) {
			runs[n-1].toMS = row.TimeMS
			continue
		}
		runs = append(runs, barColumnRun{fromMS: row.TimeMS, toMS: row.TimeMS, names: names, values: values})
	}
	return runs
}

func sameBarColumnValues(run *barColumnRun, names []string, values []any) bool {
	if len(run.names) != len(names) {
		return false
	}
	for i := range names {
		if run.names[i] != names[i] || run.values[i] != values[i] {
			return false
		}
	}
	return true
}

// updateBarColumns fills the family columns fields of the EXISTING bars of an instrument (rows ascending, every
// stored bar of the covered time span present) with the values rows carry, where the column is still NULL: a
// stored value is never overwritten. It then reads the columns back and fails unless every bar of rows has a value
// in each column it brings: on QuestDB that waits for the WAL to apply the update, and a timeout is an error the
// caller must treat as "not written". One UPDATE per column covers a run of bars with equal values, e.g. the
// bars of one trading day.
func (q Store) updateBarColumns(ctx context.Context, exs *orm.Instrument, timeFrame string, fields []*orm.BarField, rows []*orm.DataSeries) *errs.Error {
	runs := barColumnRuns(fields, rows)
	if len(runs) == 0 {
		return nil
	}
	fam := exs.BarFamily()
	for _, field := range fields {
		if field == nil || !fam.Has(field.Name) {
			return errs.NewMsg(core.ErrBadConfig, "bar column update: %v is not a column of family %s", field, fam.Name)
		}
	}
	be := q.SeriesBackend()
	table := fam.Table(timeFrame)
	timeColumn := be.BarTimeColumn()
	unlock, lockErr := q.TableReadLock(ctx, table)
	if lockErr != nil {
		return storage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	for i := range runs {
		run := &runs[i]
		// Fill-only: a column is written where it is still NULL ("not fetched yet", what a gap means). A stored
		// value is never replaced, so a value a user corrected or another writer stored in the meantime survives a
		// retry. One statement per column, because the NULL test is per column.
		for j, name := range run.names {
			fromSQL, fromArg := be.BarTimeBound(3, run.fromMS)
			toSQL, toArg := be.BarTimeBound(4, run.toMS)
			col := storage.QuoteIdent(name)
			sqlText := fmt.Sprintf("UPDATE %s SET %s = $1 WHERE sid = $2 AND %s >= %s AND %s <= %s AND %s IS NULL", storage.QuoteIdent(table),
				col, storage.QuoteIdent(timeColumn), fromSQL, storage.QuoteIdent(timeColumn), toSQL, col)
			if _, err := q.DB.Exec(ctx, sqlText, run.values[j], exs.ID, fromArg, toArg); err != nil {
				return storage.NewDbErr(core.ErrDbExecFail, err)
			}
		}
	}
	check := func() (bool, error) {
		return q.barColumnsStored(ctx, table, timeColumn, exs.ID, fields, rows)
	}
	return be.AwaitBarColumns(ctx, q.Queries, check, table, exs.ID, runs[0].fromMS, runs[len(runs)-1].toMS)
}

// barColumnsStored reads the columns of fields for the time span of rows and reports whether every bar has a
// value (the one rows carry, or one that was stored before: updates are fill-only) in each column rows bring.
func (q Store) barColumnsStored(ctx context.Context, table, timeColumn string, sid int32, fields []*orm.BarField, rows []*orm.DataSeries) (bool, error) {
	be := q.SeriesBackend()
	first, last := int64(0), int64(0)
	want := make(map[int64]*orm.DataSeries, len(rows))
	for _, row := range rows {
		if row == nil {
			continue
		}
		if len(want) == 0 || row.TimeMS < first {
			first = row.TimeMS
		}
		last = max(last, row.TimeMS)
		want[row.TimeMS] = row
	}
	cols := make([]string, 0, len(fields)+1)
	cols = append(cols, be.TimeMSExpr(storage.QuoteIdent(timeColumn)))
	for _, field := range fields {
		cols = append(cols, storage.QuoteIdent(field.Name))
	}
	fromSQL, fromArg := be.BarTimeBound(2, first)
	toSQL, toArg := be.BarTimeBound(3, last)
	sqlText := fmt.Sprintf("SELECT %s FROM %s WHERE sid = $1 AND %s >= %s AND %s <= %s", strings.Join(cols, ", "),
		storage.QuoteIdent(table), storage.QuoteIdent(timeColumn), fromSQL, storage.QuoteIdent(timeColumn), toSQL)
	dbRows, err := q.DB.Query(ctx, sqlText, sid, fromArg, toArg)
	if err != nil {
		if be.ColumnNotVisible(err) {
			return false, nil
		}
		return false, err
	}
	defer dbRows.Close()
	pending := 0
	for _, row := range want {
		for _, field := range fields {
			if val, ok := row.Values[field.Name]; ok && val != nil {
				pending++
			}
		}
	}
	for dbRows.Next() {
		got, err := dbRows.Values()
		if err != nil {
			return false, err
		}
		if len(got) != len(fields)+1 {
			return false, fmt.Errorf("bar column read returned %d columns, want %d", len(got), len(fields)+1)
		}
		ts, tsErr := stats.ToInt64(got[0])
		if tsErr != nil {
			return false, fmt.Errorf("bar column read returned time %T", got[0])
		}
		row := want[ts]
		if row == nil {
			continue
		}
		for i, field := range fields {
			val, has := row.Values[field.Name]
			if !has || val == nil {
				continue
			}
			if got[i+1] == nil {
				return false, nil
			}
			pending--
		}
	}
	if err = dbRows.Err(); err != nil {
		if be.ColumnNotVisible(err) {
			return false, nil
		}
		return false, err
	}
	return pending == 0, nil
}
