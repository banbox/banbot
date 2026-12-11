package orm

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"

	"github.com/banbox/banbot/calendar"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/utils"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	utils2 "github.com/banbox/banexg/utils"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
)

// Enrichment gaps. Bars are always stored; when the reference request of an enrichment kind fails, the bars of
// the batch are stored without the columns of that kind and the range is recorded as a gap, which the next
// download of the instrument fills.
//
// A gap is a coverage record of the existing sranges mechanism (table sranges on TimescaleDB, sranges_q on
// QuestDB) under the pseudo table "bar_enrich:<kind>" and the stored timeframe of the bars:
//
//	(sid, tbl="bar_enrich:<kind>", timeframe, [start_ms, stop_ms), has_data=true)   bars stored without the kind
//	has_data=false                                                                  a gap that was filled
//
// No bar table is named like that, so every reader that selects sranges by bar table ignores these rows, and
// the range arithmetic, the QuestDB version/tombstone handling, the in-process overlay of not yet visible
// writes and the compaction of sranges_q are reused unchanged.
//
// The stored timeframes aggregated from the downloaded one (1m -> 5m -> 15m -> 1h, see KlineAgg.AggSource)
// inherit the NULL columns, so the same batch is recorded as a gap of each of them too (aligned outward to
// their bars), and every stored timeframe is retried on its own: the retry writes the columns as a download of
// that timeframe would, DayEnd columns on the daily bar only.
//
// Ordering (QuestDB reads lag writes):
//   - the gap is written BEFORE the bars of the batch, so a crash never leaves unmarked bars;
//   - the gap of a range is cleared only after the columns written by the retry were read back from the bar
//     table; a read that times out keeps the gap;
//   - a gap whose bars are not readable is kept: only bars inside the persisted bar coverage are processed (the
//     download marks coverage after its bars became visible), and a part the bar coverage records as empty is
//     cleared because that is an explicit record, not an empty read.

const barEnrichGapPrefix = "bar_enrich:"

// barEnrichRetryPage bounds the bars one retry step reads, updates, verifies and clears.
var barEnrichRetryPage = 20000

// barEnrichGapTable is the sranges table key of the gaps of one enrichment kind.
func barEnrichGapTable(kind string) string {
	return barEnrichGapPrefix + kind
}

// IsBarEnrichGapTable reports whether an sranges table key holds enrichment gaps rather than data coverage.
func IsBarEnrichGapTable(table string) bool {
	return strings.HasPrefix(table, barEnrichGapPrefix)
}

// storedBarTimeFrame is the stored timeframe the bars of timeFrame are read from ("" when there is none).
func storedBarTimeFrame(timeFrame string) string {
	if _, ok := aggMap[timeFrame]; ok {
		return timeFrame
	}
	sub, _ := getSubTf(timeFrame)
	return sub
}

// BarEnrichGapsOf returns the ranges [Start, Stop) of the instrument's bars of timeFrame that were stored
// without the columns of one enrichment kind (BarEnrich*) and are still waiting for a retry. timeFrame may be
// an aggregated timeframe: the gaps of the stored timeframe it is read from are returned.
func (q *Queries) BarEnrichGapsOf(ctx context.Context, sid int32, timeFrame, kind string) ([]MSRange, *errs.Error) {
	if ctx == nil {
		ctx = context.Background()
	}
	stored := storedBarTimeFrame(timeFrame)
	if stored == "" || kind == "" {
		return nil, nil
	}
	gaps, err := q.getCoveredRanges(ctx, sid, barEnrichGapTable(kind), stored, 0, math.MaxInt64)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	return gaps, nil
}

// BarEnrichGaps is BarEnrichGapsOf for every enrichment kind of the instrument's bar family, merged: inside the
// returned ranges a NULL fed column (limit_up, pre_settle, ...) means "not fetched yet", never "none".
func (q *Queries) BarEnrichGaps(ctx context.Context, sid int32, timeFrame string) ([]MSRange, *errs.Error) {
	var all []MSRange
	for _, kind := range q.barFamilyOf(sid).EnrichKinds() {
		gaps, err := q.BarEnrichGapsOf(ctx, sid, timeFrame, kind)
		if err != nil {
			return nil, err
		}
		all = append(all, gaps...)
	}
	return mergeMSRanges(all), nil
}

// HasBarEnrichGap reports whether any stored timeframe of the instrument has bars waiting for the enrichment
// of kind ("" = any kind of its family): one read for an instrument without gaps, none for an instrument whose
// family has no fed columns.
func (q *Queries) HasBarEnrichGap(ctx context.Context, ins *Instrument, kind string) (bool, *errs.Error) {
	if ins == nil {
		return false, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	for _, k := range ins.BarFamily().EnrichKinds() {
		if kind != "" && kind != k {
			continue
		}
		tfs, err := q.barEnrichGapTimeframes(ctx, ins.ID, k)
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
func (q *Queries) recordBarEnrichGap(ctx context.Context, sid int32, timeFrame, kind string, startMS, stopMS int64) *errs.Error {
	if startMS >= stopMS {
		return nil
	}
	if err := q.UpdateSRanges(ctx, sid, barEnrichGapTable(kind), timeFrame, startMS, stopMS, true); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// clearBarEnrichGap marks [startMS, stopMS) as filled. The caller has verified the stored columns first.
func (q *Queries) clearBarEnrichGap(ctx context.Context, sid int32, timeFrame, kind string, startMS, stopMS int64) *errs.Error {
	if startMS >= stopMS {
		return nil
	}
	if err := q.UpdateSRanges(ctx, sid, barEnrichGapTable(kind), timeFrame, startMS, stopMS, false); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

// questBarEnrichGapState reads the PERSISTED gap records (not the in-process overlay) of [startMS, stopMS) and
// reports whether the whole range is a pending gap (pending) and whether none of it is (clear).
func questBarEnrichGapState(ctx context.Context, q *Queries, sid int32, timeFrame, kind string, startMS, stopMS int64) (pending, clear bool, err error) {
	unlock := q.LockCompactTableRead("sranges_q")
	defer unlock()
	spans, err := q.loadSRangesSpansFromDB(ctx, sid, barEnrichGapTable(kind), timeFrame, startMS, stopMS)
	if err != nil {
		return false, false, err
	}
	covered := make([]MSRange, 0, len(spans))
	for _, span := range spans {
		if span.HasData && span.StopMs > span.StartMs {
			covered = append(covered, MSRange{Start: span.StartMs, Stop: span.StopMs})
		}
	}
	covered = mergeMSRanges(covered)
	return len(subtractMSRanges(MSRange{Start: startMS, Stop: stopMS}, covered)) == 0, len(covered) == 0, nil
}

// confirmBarEnrichGap waits until QuestDB's persisted sranges show the gap state the caller just wrote for
// [startMS, stopMS): pending (the gap was recorded) or cleared. A timeout is reported and changes nothing: the
// written record stays, and a gap is never dropped or re-created because one read did not show it yet.
// TimescaleDB writes are visible at commit, so there is nothing to wait for.
func confirmBarEnrichGap(ctx context.Context, q *Queries, sid int32, timeFrame, kind string, startMS, stopMS int64, pending bool) *errs.Error {
	if !q.isQuestDB() || startMS >= stopMS {
		return nil
	}
	ok, err := questWaitForCondition(ctx, klineInsertQuestVisibilityGrace, questReadAfterWritePollInterval, func() (bool, error) {
		isPending, isClear, err := questBarEnrichGapState(ctx, q, sid, timeFrame, kind, startMS, stopMS)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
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
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		return errs.NewMsg(core.ErrTimeout,
			"questdb bar enrichment gap not visible before timeout: sid=%d timeframe=%s kind=%s start=%d end=%d pending=%v",
			sid, timeFrame, kind, startMS, stopMS, pending)
	}
	return nil
}

// warnBarEnrich logs an enrichment problem (replaced by tests).
var warnBarEnrich = func(msg string, fields ...zap.Field) {
	log.Warn(msg, fields...)
}

// barBatchEnricher is the enrichment of the bar batches of ONE download: it turns each batch into family rows,
// fills the fed columns and, when a reference request fails, records the batch as an enrichment gap before the
// caller stores the bars. The failure is logged once per download.
type barBatchEnricher struct {
	enricher  *BarEnricher
	exs       *Instrument
	timeFrame string
	cal       *calendar.Calendar
	tfMS      int64
	// derived are the stored timeframes aggregated from the bars of this download.
	derived []*KlineAgg
	// record writes the gap of one kind for the bars of timeFrame in [startMS, stopMS).
	record func(kind, timeFrame string, startMS, stopMS int64) *errs.Error
	// warned is set once the failure of this download was logged.
	warned bool
	// recorded is the hull of the gaps written per kind.
	recorded map[string]MSRange
}

// rows returns the batch as family rows with the fed columns the venue served. A returned error means the gap
// could not be recorded: the batch must not be stored, because its bars would lack their marker.
func (b *barBatchEnricher) rows(batch []*banexg.Kline) ([]*DataSeries, *errs.Error) {
	rows := KLinesToSeries(b.exs, b.timeFrame, batch, nil, false, true)
	enrichErr := b.enricher.Enrich(rows)
	if enrichErr == nil || len(batch) == 0 {
		return rows, nil
	}
	kinds := b.enricher.FailedKinds()
	if !b.warned {
		b.warned = true
		warnBarEnrich("bar enrichment fail, bars are stored without it and retried by the next download",
			zap.String("symbol", b.exs.Symbol), zap.Int32("sid", b.exs.ID), zap.String("tf", b.timeFrame),
			zap.Strings("kinds", kinds), zap.String("err", enrichErr.Short()))
	}
	first, last := batch[0].Time, batch[len(batch)-1].Time
	startMS, stopMS := min(first, last), b.cal.NextBar(b.tfMS, max(first, last))
	for _, kind := range kinds {
		if err := b.record(kind, b.timeFrame, startMS, stopMS); err != nil {
			return nil, err
		}
		for _, agg := range b.derived {
			// The aggregated bars that include a bar of the batch are built from NULL columns.
			aggStart := b.cal.Align(agg.MSecs, startMS)
			aggStop := b.cal.NextBar(agg.MSecs, b.cal.Align(agg.MSecs, max(first, last)))
			if err := b.record(kind, agg.TimeFrame, aggStart, aggStop); err != nil {
				return nil, err
			}
		}
		if b.recorded == nil {
			b.recorded = make(map[string]MSRange, 2)
		}
		hull, ok := b.recorded[kind]
		if !ok {
			hull = MSRange{Start: startMS, Stop: stopMS}
		}
		hull.Start, hull.Stop = min(hull.Start, startMS), max(hull.Stop, stopMS)
		b.recorded[kind] = hull
	}
	return rows, nil
}

// newBarBatchEnricher returns the batch enrichment of a download, nil when there is nothing to enrich.
func (q *Queries) newBarBatchEnricher(exchange banexg.BanExchange, exs *Instrument, timeFrame string, startMS, endMS int64, warned bool) *barBatchEnricher {
	cal := q.calendarOf(exs)
	enricher := NewBarEnricher(exchange, exs, timeFrame, cal)
	if enricher == nil {
		return nil
	}
	enricher.SetRange(startMS, endMS)
	return &barBatchEnricher{
		enricher: enricher, exs: exs, timeFrame: timeFrame, cal: cal, tfMS: int64(utils2.TFToSecs(timeFrame)) * 1000,
		warned: warned, derived: derivedBarTimeframes(cal, timeFrame),
		record: func(kind, tf string, startMS, stopMS int64) *errs.Error {
			// Not the download context: the marker of bars about to be stored must not be lost to a cancel.
			return q.recordBarEnrichGap(context.Background(), exs.ID, tf, kind, startMS, stopMS)
		},
	}
}

// derivedBarTimeframes lists the stored timeframes built by aggregation from the bars of timeFrame on cal,
// directly or through another aggregated timeframe.
func derivedBarTimeframes(cal *calendar.Calendar, timeFrame string) []*KlineAgg {
	chain := map[string]bool{timeFrame: true}
	var out []*KlineAgg
	for _, item := range aggList {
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
func (q *Queries) barEnrichGapTimeframes(ctx context.Context, sid int32, kind string) ([]string, *errs.Error) {
	table := barEnrichGapTable(kind)
	sqlText := `SELECT DISTINCT timeframe FROM sranges WHERE sid = $1 AND tbl = $2 AND has_data`
	var unlock func()
	if q.isQuestDB() {
		sqlText = `SELECT DISTINCT timeframe FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms WHERE sid = $1 AND tbl = $2)
WHERE coalesce(is_deleted, false) = false AND has_data = true`
		unlock = q.LockCompactTableRead("sranges_q")
	}
	seen := map[string]bool{}
	rows, err := q.db.Query(ctx, sqlText, sid, table)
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
	if unlock != nil {
		unlock()
	}
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	var out []string
	for _, tf := range StoredKlineTimeframes() {
		if !seen[tf] && q.isQuestDB() {
			seen[tf] = len(q.cachedSRanges(sid, table, tf)) > 0
		}
		if seen[tf] {
			out = append(out, tf)
		}
	}
	return out, nil
}

// confirmBarEnrichGaps waits for the gaps a download recorded to be persisted-visible on QuestDB. Best effort:
// a timeout is logged, the records stay.
func (q *Queries) confirmBarEnrichGaps(ctx context.Context, b *barBatchEnricher) {
	if b == nil || !q.isQuestDB() {
		return
	}
	for kind, hull := range b.recorded {
		// Batches in between may have been enriched: only the first recorded bar is certain to be pending.
		if err := confirmBarEnrichGap(ctx, q, b.exs.ID, b.timeFrame, kind, hull.Start, hull.Start+1, true); err != nil {
			warnBarEnrich("bar enrichment gap is recorded but not visible yet", zap.String("symbol", b.exs.Symbol),
				zap.Int32("sid", b.exs.ID), zap.String("tf", b.timeFrame), zap.String("kind", kind), zap.String("err", err.Short()))
		}
	}
}

// delBarEnrichGaps drops the pending gaps of an instrument's timeframe (its bars were deleted).
func (q *Queries) delBarEnrichGaps(ctx context.Context, exs *Instrument, timeFrame string) *errs.Error {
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
	gaps(ctx context.Context, kind string) ([]MSRange, *errs.Error)
	// coverage returns the bar coverage records overlapping [startMS, stopMS) (has_data or known-empty).
	coverage(ctx context.Context, startMS, stopMS int64) ([]*SRange, *errs.Error)
	// barTimes returns the start times of the stored bars of [startMS, stopMS), ascending, at most limit.
	barTimes(ctx context.Context, startMS, stopMS int64, limit int) ([]int64, *errs.Error)
	// writeColumns writes the values of fields onto the stored bars and returns nil only when they were read
	// back from the bar table.
	writeColumns(ctx context.Context, fields []*BarField, rows []*DataSeries) *errs.Error
	// clearGap marks [startMS, stopMS) of a kind as filled.
	clearGap(ctx context.Context, kind string, startMS, stopMS int64) *errs.Error
}

// queriesBarEnrichStore is the barEnrichStore of a database session.
type queriesBarEnrichStore struct {
	q         *Queries
	exs       *Instrument
	timeFrame string
}

func (s queriesBarEnrichStore) gaps(ctx context.Context, kind string) ([]MSRange, *errs.Error) {
	return s.q.BarEnrichGapsOf(ctx, s.exs.ID, s.timeFrame, kind)
}

func (s queriesBarEnrichStore) coverage(ctx context.Context, startMS, stopMS int64) ([]*SRange, *errs.Error) {
	spans, err := s.q.ListSRanges(ctx, s.exs.ID, s.exs.BarTable(s.timeFrame), s.timeFrame, startMS, stopMS)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	return spans, nil
}

func (s queriesBarEnrichStore) barTimes(ctx context.Context, startMS, stopMS int64, limit int) ([]int64, *errs.Error) {
	return s.q.barTimes(ctx, s.exs, s.timeFrame, startMS, stopMS, limit)
}

func (s queriesBarEnrichStore) writeColumns(ctx context.Context, fields []*BarField, rows []*DataSeries) *errs.Error {
	return s.q.updateBarColumns(ctx, s.exs, s.timeFrame, fields, rows)
}

// clearGap clears the gap and, on QuestDB, waits for the clear to be persisted-visible.
func (s queriesBarEnrichStore) clearGap(ctx context.Context, kind string, startMS, stopMS int64) *errs.Error {
	if err := s.q.clearBarEnrichGap(ctx, s.exs.ID, s.timeFrame, kind, startMS, stopMS); err != nil {
		return err
	}
	return confirmBarEnrichGap(ctx, s.q, s.exs.ID, s.timeFrame, kind, startMS, stopMS, false)
}

// RetryBarEnrichGaps fills the pending enrichment gaps of an instrument's stored timeframe from the venue's
// capabilities: the reference records of each gap are requested again, the fed columns are written onto the
// stored bars, read back, and only then is the gap cleared. It returns the number of bars whose gap was
// cleared. An error (a failed request, a write that did not become visible) leaves the remaining gaps pending
// for the next call; nothing is requested when there is no gap or the venue lacks the capability.
func RetryBarEnrichGaps(ctx context.Context, sess *Queries, exchange banexg.BanExchange, exs *Instrument, timeFrame string) (int, *errs.Error) {
	if sess == nil || exs == nil || exs.ID <= 0 || exchange == nil || !exs.BarFamily().NeedsEnrich() {
		return 0, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	store := queriesBarEnrichStore{q: sess, exs: exs, timeFrame: timeFrame}
	return retryBarEnrichGaps(ctx, store, exchange, exs, timeFrame, sess.calendarOf(exs))
}

func retryBarEnrichGaps(ctx context.Context, store barEnrichStore, exchange banexg.BanExchange, exs *Instrument, timeFrame string, cal *calendar.Calendar) (int, *errs.Error) {
	filled := 0
	for _, kind := range exs.BarFamily().EnrichKinds() {
		if NewBarEnricher(exchange, exs, timeFrame, cal).only(kind) == nil {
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
				enricher := NewBarEnricher(exchange, exs, timeFrame, cal).only(kind)
				num, err := retryBarEnrichSpan(ctx, store, enricher, exs, timeFrame, kind, start, stop)
				filled += num
				if err != nil {
					return filled, err
				}
			}
		}
	}
	return filled, nil
}

// retryBarEnrichSpan fills one gap range that lies inside the bar coverage, page by page.
func retryBarEnrichSpan(ctx context.Context, store barEnrichStore, enricher *BarEnricher, exs *Instrument, timeFrame, kind string, startMS, stopMS int64) (int, *errs.Error) {
	enricher.SetRange(startMS, stopMS)
	fields := exs.BarFamily().enrichFields(kind)
	filled := 0
	cursor := startMS
	for cursor < stopMS {
		if err := ctx.Err(); err != nil {
			return filled, errs.New(errs.CodeRunTime, err)
		}
		times, err := store.barTimes(ctx, cursor, stopMS, barEnrichRetryPage)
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
		rows := make([]*DataSeries, len(times))
		for i, ts := range times {
			rows[i] = &DataSeries{Sid: exs.ID, TimeMS: ts, TimeFrame: timeFrame, Values: make(map[string]any, len(fields))}
		}
		if err = enricher.Enrich(rows); err != nil {
			return filled, err
		}
		if err = store.writeColumns(ctx, fields, rows); err != nil {
			return filled, err
		}
		pageStop := stopMS
		if len(times) >= barEnrichRetryPage {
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
func (q *Queries) barTimes(ctx context.Context, exs *Instrument, timeFrame string, startMS, stopMS int64, limit int) ([]int64, *errs.Error) {
	table := exs.BarTable(timeFrame)
	unlock, lockErr := q.tableReadLock(ctx, table)
	if lockErr != nil {
		return nil, NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	sqlText := fmt.Sprintf("SELECT time FROM %s WHERE sid = $1 AND time >= $2 AND time < $3 ORDER BY time LIMIT %d",
		quoteIdent(table), limit)
	args := []any{exs.ID, startMS, stopMS}
	if q.isQuestDB() {
		sqlText = fmt.Sprintf("SELECT cast(ts as long)/1000 FROM %s WHERE sid = $1 AND ts >= cast($2 as timestamp) AND ts < cast($3 as timestamp) ORDER BY ts LIMIT %d",
			quoteIdent(table), limit)
		args = []any{exs.ID, startMS * 1000, min(stopMS, barMaxTimeMS) * 1000}
	}
	rows, err := q.db.Query(ctx, sqlText, args...)
	if err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	defer rows.Close()
	var out []int64
	for rows.Next() {
		var ts int64
		if err = rows.Scan(&ts); err != nil {
			return nil, NewDbErr(core.ErrDbReadFail, err)
		}
		out = append(out, ts)
	}
	if err = rows.Err(); err != nil {
		return nil, NewDbErr(core.ErrDbReadFail, err)
	}
	return out, nil
}

// barMaxTimeMS bounds a time argument sent to QuestDB as a timestamp (year 9999).
const barMaxTimeMS = int64(253402300799000)

// barTimeBound is the SQL placeholder and the argument of a bar time bound: the int8 column on TimescaleDB, the
// designated timestamp (microseconds) on QuestDB.
func barTimeBound(quest bool, pos int, timeMS int64) (string, any) {
	if quest {
		return fmt.Sprintf("cast($%d as timestamp)", pos), timeMS * 1000
	}
	return fmt.Sprintf("$%d", pos), timeMS
}

// barColumnRun is a run of consecutive bars that get the same values for the same columns.
type barColumnRun struct {
	fromMS, toMS int64
	names        []string
	values       []any
}

// barColumnRuns groups rows (ascending) into runs of identical non-NULL values of fields. Bars without any
// value form no run: nothing is written for them, a stored value is never replaced by NULL.
func barColumnRuns(fields []*BarField, rows []*DataSeries) []barColumnRun {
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

// updateBarColumns writes the values rows carry for the family columns fields onto the EXISTING bars of an
// instrument (rows ascending, every stored bar of the covered time span present), then reads the columns back
// and fails unless every written value is visible: on QuestDB that waits for the WAL to apply the update, and
// a timeout is an error the caller must treat as "not written". One UPDATE covers a run of bars with equal
// values, e.g. the bars of one trading day.
func (q *Queries) updateBarColumns(ctx context.Context, exs *Instrument, timeFrame string, fields []*BarField, rows []*DataSeries) *errs.Error {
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
	quest := q.isQuestDB()
	table := fam.Table(timeFrame)
	timeColumn := KLineSeriesTimeColumnForBackend(quest)
	unlock, lockErr := q.tableReadLock(ctx, table)
	if lockErr != nil {
		return NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	for i := range runs {
		run := &runs[i]
		assigns := make([]string, len(run.names))
		args := make([]any, 0, len(run.names)+3)
		for j, name := range run.names {
			assigns[j] = fmt.Sprintf("%s = $%d", quoteIdent(name), j+1)
			args = append(args, run.values[j])
		}
		n := len(run.names)
		fromSQL, fromArg := barTimeBound(quest, n+2, run.fromMS)
		toSQL, toArg := barTimeBound(quest, n+3, run.toMS)
		sqlText := fmt.Sprintf("UPDATE %s SET %s WHERE sid = $%d AND %s >= %s AND %s <= %s", quoteIdent(table),
			strings.Join(assigns, ", "), n+1, quoteIdent(timeColumn), fromSQL, quoteIdent(timeColumn), toSQL)
		args = append(args, exs.ID, fromArg, toArg)
		if _, err := q.db.Exec(ctx, sqlText, args...); err != nil {
			return NewDbErr(core.ErrDbExecFail, err)
		}
	}
	check := func() (bool, error) {
		return q.barColumnsStored(ctx, table, timeColumn, exs.ID, fields, rows)
	}
	if !quest {
		ok, err := check()
		if err != nil {
			return NewDbErr(core.ErrDbReadFail, err)
		}
		if !ok {
			return errs.NewMsg(core.ErrDbExecFail, "bar column update not stored: table=%s sid=%d start=%d end=%d",
				table, exs.ID, runs[0].fromMS, runs[len(runs)-1].toMS)
		}
		return nil
	}
	ok, err := questWaitForCondition(ctx, klineInsertQuestVisibilityGrace, questReadAfterWritePollInterval, check)
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		return errs.NewMsg(core.ErrTimeout, "questdb bar column update not visible before timeout: table=%s sid=%d start=%d end=%d",
			table, exs.ID, runs[0].fromMS, runs[len(runs)-1].toMS)
	}
	return nil
}

// barColumnsStored reads the columns of fields for the time span of rows and reports whether every non-NULL
// value rows carry is stored on its bar.
func (q *Queries) barColumnsStored(ctx context.Context, table, timeColumn string, sid int32, fields []*BarField, rows []*DataSeries) (bool, error) {
	quest := q.isQuestDB()
	first, last := int64(0), int64(0)
	want := make(map[int64]*DataSeries, len(rows))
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
	if quest {
		cols = append(cols, fmt.Sprintf("cast(%s as long)/1000", quoteIdent(timeColumn)))
	} else {
		cols = append(cols, quoteIdent(timeColumn))
	}
	for _, field := range fields {
		cols = append(cols, quoteIdent(field.Name))
	}
	fromSQL, fromArg := barTimeBound(quest, 2, first)
	toSQL, toArg := barTimeBound(quest, 3, last)
	sqlText := fmt.Sprintf("SELECT %s FROM %s WHERE sid = $1 AND %s >= %s AND %s <= %s", strings.Join(cols, ", "),
		quoteIdent(table), quoteIdent(timeColumn), fromSQL, quoteIdent(timeColumn), toSQL)
	dbRows, err := q.db.Query(ctx, sqlText, sid, fromArg, toArg)
	if err != nil {
		if quest && isQuestColumnNotVisibleErr(err) {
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
		ts, tsErr := utils.ToInt64(got[0])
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
			wantNum, wantErr := utils.ToFloat64(val)
			gotNum, gotErr := utils.ToFloat64(got[i+1])
			if wantErr != nil || gotErr != nil || wantNum != gotNum {
				return false, nil
			}
			pending--
		}
	}
	if err = dbRows.Err(); err != nil {
		if quest && isQuestColumnNotVisibleErr(err) {
			return false, nil
		}
		return false, err
	}
	return pending == 0, nil
}
