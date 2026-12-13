package orm

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// questSeries is the K-line and series side of the quest backend.
type questSeries struct{ *questBackend }

// QuestDB implementation of SeriesDialect, KlineOps, SRangeOps and SeriesOps. Tables are WAL tables written
// asynchronously and versioned tables are read with LATEST BY; the operations that precede a dependent read wait
// for visibility.

func (*questBackend) BarTimeColumn() string { return "ts" }

func (*questBackend) TimeMSExpr(col string) string { return "cast(" + col + " as long)/1000" }

func (*questBackend) TimeRangeCond(col string) string {
	return "cast(" + col + " as long) >= $2 AND cast(" + col + " as long) < $3"
}

func (*questBackend) TimeRangeArg(ms int64) any { return ms * 1000 }

func (*questBackend) SeriesTimeArg(ms int64) any { return time.UnixMilli(ms).UTC() }

func (*questBackend) BarTimeBound(pos int, ms int64) (string, any) {
	return fmt.Sprintf("cast($%d as timestamp)", pos), ms * 1000
}

func (*questBackend) BarTimesSQL(table string, sid int32, startMS, stopMS int64, limit int) (string, []any) {
	return fmt.Sprintf("SELECT cast(ts as long)/1000 FROM %s WHERE sid = $1 AND ts >= cast($2 as timestamp) AND ts < cast($3 as timestamp) ORDER BY ts LIMIT %d",
		table, limit), []any{sid, startMS * 1000, min(stopMS, barMaxTimeMS) * 1000}
}

func (*questBackend) SidTimeRangeSQL(table, where string) string {
	return fmt.Sprintf("select sid,min(cast(ts as long)/1000),max(cast(ts as long)/1000) from %s%s group by sid", table, where)
}

func (*questBackend) FieldSelect(col, _ string) string { return col }

func (*questBackend) PushLimit() bool { return false }

func (*questBackend) SeriesUpsertTail(SeriesBinding) string { return "" }

func (*questBackend) MissingTableIsEmpty(error) bool { return false }

func (*questBackend) SeriesColumnType(fieldType string) string {
	switch fieldType {
	case "float":
		return "DOUBLE"
	case "int":
		return "LONG"
	case "string", "json":
		return "STRING"
	case "bool":
		return "BOOLEAN"
	}
	return pgSeriesColumnType(fieldType)
}

func (b questSeries) SeriesTableDDL(info *SeriesInfo) string {
	binding := normalizedSeriesBinding(info.Binding)
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s) timestamp(%s) PARTITION BY %s WAL DEDUP UPSERT KEYS(%s, %s)",
		quoteIdent(binding.Table),
		strings.Join(seriesColumnDefs(b, binding, "TIMESTAMP"), ", "),
		quoteIdent(binding.TimeColumn),
		seriesQuestPartitionBy(info.TimeFrame),
		quoteIdent(binding.SIDColumn),
		quoteIdent(binding.TimeColumn),
	)
}

func (b questSeries) AddColumnSQL(table string, field SeriesField) string {
	return addColumnSQL(b, table, field)
}

func (*questBackend) IgnoreAddColumnError(err error) bool {
	return isQuestDuplicateColumnErr(err) || isQuestAddColumnNoopErr(err)
}

func (*questBackend) ColumnNotVisible(err error) bool { return isQuestColumnNotVisibleErr(err) }

func (*questBackend) SchemaTypeName(raw string) string {
	return strings.ToUpper(strings.TrimSpace(raw))
}

func (b questSeries) TransferColumnType(typ string, from SeriesDialect) (string, error) {
	return transferColumnType(typ, from, b)
}

func (*questBackend) ArchiveQuestFlag() bool { return true }

func (*questBackend) SRangesBySidSQL() string {
	return `SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data
FROM (
  SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data, is_deleted
  FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms
  WHERE sid = $1
)
WHERE coalesce(is_deleted, false) = false
ORDER BY tbl, timeframe, start_ms`
}

func (*questBackend) SRangeSidsSQL(tables []string) (string, []any) {
	predicates, args := srangeSidsPredicates(tables)
	whereClause := ""
	if len(predicates) > 0 {
		whereClause = "AND (" + strings.Join(predicates, " OR ") + ")"
	}
	return fmt.Sprintf(`SELECT DISTINCT sid FROM (
  SELECT sid, tbl FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms)
  WHERE coalesce(is_deleted, false) = false %s
) ORDER BY sid`, whereClause), args
}

func (*questBackend) SRangeSummaryFrom(args ListSeriesRangeSummariesArgs, where string) string {
	keyArgs := args
	keyArgs.HasData = nil
	keyWhere, _ := buildSeriesRangeSummaryWhere(keyArgs)
	return fmt.Sprintf(`FROM (
    SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data, is_deleted
    FROM sranges_q LATEST BY sid, tbl, timeframe, start_ms
    WHERE %s
  )
  WHERE coalesce(is_deleted, false) = false AND %s`, keyWhere, where)
}

func (*questBackend) ZeroSRangesSQL() string {
	return `SELECT sid, tbl, timeframe
FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms)
WHERE has_data = true AND coalesce(is_deleted, false) = false AND (stop_ms = 0 OR start_ms = 0)`
}

func (*questBackend) GapTimeframesSQL() string {
	return `SELECT DISTINCT timeframe FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms WHERE sid = $1 AND tbl = $2)
WHERE coalesce(is_deleted, false) = false AND has_data = true`
}

// KlineOps

func (*questBackend) KLineTimes(q *Queries, sid int32, tf string, startMs, endMs int64) ([]int64, *errs.Error) {
	return q.getKLineTimesQuest(sid, tf, startMs, endMs)
}

func (*questBackend) KLineTimeRange(q *Queries, sid int32, tf string) (int64, int64, *errs.Error) {
	return q.getKLineTimeRangeQuest(sid, tf)
}

func (*questBackend) KlineNum(q *Queries, sid int32, tf string, start, end int64) int {
	return q.getKlineNumQuest(sid, tf, start, end)
}

func (*questBackend) QueryKlinesRange(q *Queries, sid int32, tf string, startMS, endMS int64) ([]*banexg.Kline, error) {
	return queryKlinesRangeQuest(q, sid, tf, startMS, endMS)
}

func (*questBackend) QuerySeriesBatch(q *Queries, fam *BarFamily, exsMap map[int32]*Instrument, tf string, fields []string,
	startMs, finishEndMS, tfMSecs int64, handle func(int32, []*DataSeries)) *errs.Error {
	return q.querySeriesBatchQuest(fam, exsMap, tf, fields, startMs, finishEndMS, tfMSecs, handle)
}

func (*questBackend) QuerySeriesRows(q *Queries, exs *Instrument, tf string, fields []string, startMs, finishEndMS int64,
	limit int, revRead, boundedReverse bool) ([]*DataSeries, string, *errs.Error) {
	return q.querySeriesRowsQuest(exs, tf, fields, startMs, finishEndMS, limit, revRead, boundedReverse)
}

func (*questBackend) QueryUnfinish(q *Queries, sid int32, tf string, barStartMS int64) (*banexg.Kline, int64, *int64, error) {
	return q.queryUnfinishQuest(sid, tf, barStartMS)
}

func (*questBackend) SetUnfinish(q *Queries, sid int32, tf string, endMS int64, bar *banexg.Kline, options KlineRuntimeOptions) *errs.Error {
	return q.setUnfinishQuest(sid, tf, endMS, bar, options)
}

func (*questBackend) PurgeKlineUn(q *Queries) *errs.Error { return q.purgeKlineUnQuest() }

func (*questBackend) DelKLineUn(ctx context.Context, q *Queries, sid int32, tf string) *errs.Error {
	return q.delKLineUnQuest(ctx, sid, tf)
}

func (*questBackend) DelistMS(_ *Queries, _ int32, exs *Instrument) (int64, *errs.Error) {
	if exs != nil {
		return exs.DelistMs, nil
	}
	return 0, nil
}

func (*questBackend) AggregateBars(q *Queries, job *aggJob) *errs.Error {
	return q.refreshAggQuest(job)
}

func (*questBackend) DelBarTableSids(q *Queries, fam *BarFamily, tf string, delSids map[int32]bool) *errs.Error {
	return q.delBarTableSidsQuest(fam, tf, delSids)
}

func (*questBackend) HoleDetectionCovered(q *Queries, exs *Instrument, tf string, startMS, endMS int64) bool {
	cachedTrue := q.cachedSRanges(exs.ID, exs.BarTable(tf), tf)
	if len(cachedTrue) == 0 {
		return false
	}
	return len(subtractMSRanges(MSRange{Start: startMS, Stop: endMS}, cachedTrue)) == 0
}

func (*questBackend) BeginInsert(_ context.Context, q *Queries) (*InsertUnit, error) {
	return &InsertUnit{Write: q}, nil
}

func (*questBackend) InsertRows(q *Queries, fam *BarFamily, tf string, rows []*DataSeries) (int64, *errs.Error) {
	return q.insertOHLCVRowsLeased(fam, tf, rows)
}

func (*questBackend) InsertRowsLocked(ctx context.Context, q *Queries, fam *BarFamily, tf string, rows []*DataSeries) (int64, *errs.Error) {
	return q.insertOHLCVRowsLockedQuest(ctx, fam, tf, rows)
}

func (*questBackend) WriteCounted(bool) bool { return true }

func (*questBackend) AwaitKlineTimestamp(ctx context.Context, q *Queries, sid int32, tf string, timeMS int64) *errs.Error {
	return waitForQuestKlineTimestampVisible(ctx, q, sid, tf, timeMS)
}

func (*questBackend) AwaitKlineCoverage(ctx context.Context, q *Queries, sid int32, tf string, startMS, endMS int64) *errs.Error {
	return waitForQuestKlineCoverageVisible(ctx, q, sid, tf, startMS, endMS)
}

func (*questBackend) AwaitTableWal(ctx context.Context, q *Queries, table, what string) error {
	return waitForQuestWalApplied(ctx, q, table, what)
}

func (*questBackend) GetInsKline(ctx context.Context, q *Queries, sid int32, tf string) (*InsKline, error) {
	return q.getInsKlineQuest(ctx, sid, tf)
}

func (*questBackend) GetAllInsKlines(ctx context.Context, q *Queries) ([]*InsKline, error) {
	return q.getAllInsKlinesQuest(ctx)
}

func (*questBackend) DelInsKline(ctx context.Context, q *Queries, sid int32, tf string, ts time.Time) error {
	return q.delInsKlineQuest(ctx, sid, tf, ts)
}

func (*questBackend) InsKlineVersion(ctx context.Context, q *Queries) (time.Time, error) {
	return q.reserveMetadataVersions(ctx, "ins_kline_q", 1, time.Time{})
}

func (*questBackend) AddInsKline(ctx context.Context, q *Queries, arg AddInsKlineParams, ts time.Time) (time.Time, error) {
	return q.addInsKlineQuest(ctx, arg, ts)
}

func (*questBackend) RecoverPendingIns(ctx context.Context, q *Queries, job *InsKline) (bool, *errs.Error) {
	return q.recoverPendingInsQuest(ctx, job)
}

func (*questBackend) InsertGrace(q *Queries) time.Duration {
	// QuestDB may take longer to publish sranges_q while many historical K-line batches are written
	// concurrently: the grace absorbs that WAL backlog, callers still validate the physical rows.
	return q.storage.visibility().Grace().Timeout
}

func (*questBackend) CheckInsertOwnerExit(context.Context, *Queries, int32, string) *errs.Error {
	return nil
}

func (b questSeries) DownloadSession(_ context.Context, sess *Queries) (*Queries, func(), *errs.Error) {
	if sess == nil {
		// A historical download can wait minutes for an exchange Retry-After.
		// Do not hold one QuestDB connection across that external wait; the
		// pool-backed session lets each DB operation acquire a live connection.
		return b.s.NewQueries(b.s.Pool()), nil, nil
	}
	// Use the pool as DBTX so each operation acquires its own connection and recursive retries do not
	// accumulate leases.
	if pool := sess.storage.Pool(); pool != nil {
		sess = NewWithStorage(pool, sess.storage)
	}
	return sess, nil, nil
}

func (*questBackend) ConfirmBarEnrichGap(ctx context.Context, q *Queries, sid int32, tf, kind string, startMS, stopMS int64, pending bool) *errs.Error {
	return confirmBarEnrichGapQuest(ctx, q, sid, tf, kind, startMS, stopMS, pending)
}

func (*questBackend) ConfirmBarEnrichGaps(ctx context.Context, q *Queries, b *barBatchEnricher) {
	q.confirmBarEnrichGapsQuest(ctx, b)
}

func (*questBackend) AwaitBarColumns(ctx context.Context, q *Queries, check func() (bool, error), table string, sid int32, fromMS, toMS int64) *errs.Error {
	ok, err := q.waitGrace(ctx, check)
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		return errs.NewMsg(core.ErrTimeout, "questdb bar column update not visible before timeout: table=%s sid=%d start=%d end=%d",
			table, sid, fromMS, toMS)
	}
	return nil
}

func (*questBackend) TableColumns(ctx context.Context, q *Queries, table string) ([]ColumnInfo, error) {
	columns, err := qdbx.QueryColumns(ctx, q.db, table)
	if err != nil {
		return nil, err
	}
	out := make([]ColumnInfo, len(columns))
	for i, c := range columns {
		out[i] = ColumnInfo{Name: c.Name, Type: c.Type}
	}
	return out, nil
}

func (*questBackend) PhysicalManifestSupport() *errs.Error {
	return errs.NewMsg(errs.CodeNotSupport, "physical K-line manifest currently requires TimescaleDB")
}

func (*questBackend) EnsureCompression(context.Context) *errs.Error { return nil }

// SRangeOps

func (*questBackend) ListSRanges(ctx context.Context, q *Queries, sid int32, table, tf string, startMs, stopMs int64) ([]*SRange, error) {
	return q.listSRangesQuest(ctx, sid, table, tf, startMs, stopMs)
}

func (*questBackend) CoveredRanges(ctx context.Context, q *Queries, sid int32, table, tf string, startMs, stopMs int64) ([]MSRange, error) {
	return q.coveredRangesQuest(ctx, sid, table, tf, startMs, stopMs)
}

func (*questBackend) UpdateSRanges(ctx context.Context, q *Queries, sid int32, table, tf string, startMs, stopMs int64, hasData bool) error {
	return q.updateSRangesQuest(ctx, sid, table, tf, startMs, stopMs, hasData)
}

func (*questBackend) UpdateSRangesWithHoles(ctx context.Context, q *Queries, sid int32, table, tf string, startMs, stopMs int64, holes []MSRange) error {
	return q.updateSRangesWithHolesQuest(ctx, sid, table, tf, startMs, stopMs, holes)
}

func (*questBackend) DelKInfo(ctx context.Context, q *Queries, sid int32, table, tf string) *errs.Error {
	return q.delKInfoQuest(ctx, sid, table, tf)
}

func (*questBackend) GetKlineRange(ctx context.Context, q *Queries, sid int32, table, tf string) (int64, int64) {
	return q.getKlineRangeQuest(ctx, sid, table, tf)
}

func (*questBackend) BarTableRanges(ctx context.Context, q *Queries, sids []int32, table, tf string) map[int32][2]int64 {
	return q.barTableRangesQuest(ctx, sids, table, tf)
}

func (*questBackend) SRangeLock(q *Queries) func() { return q.LockCompactTableRead("sranges_q") }

func (*questBackend) SRangeWritten(q *Queries, sid int32, table, tf string) bool {
	return len(q.cachedSRanges(sid, table, tf)) > 0
}

func (*questBackend) RepairMissingPartition(ctx context.Context, q *Queries, err error, reason string) (bool, error) {
	repair := parseQuestDBMissingPartitionRepair(err)
	if repair == nil {
		return false, nil
	}
	log.Warn("repairing questdb missing partition",
		zap.String("table", repair.Table),
		zap.String("partition", repair.Partition),
		zap.String("reason", reason),
		zap.Error(err))
	_, execErr := q.db.Exec(ctx, repair.SQL())
	if execErr != nil {
		return false, execErr
	}
	return true, nil
}

// SeriesOps

func (*questBackend) SeriesCoverage(ctx context.Context, q *Queries, sid int32, table, tf string, startMS, endMS int64) ([]MSRange, bool, error) {
	covered, err := q.getCoveredRanges(ctx, sid, table, tf, startMS, endMS)
	if err != nil {
		return nil, false, err
	}
	return covered, len(covered) > 0, nil
}

func (*questBackend) ExistingColumns(ctx context.Context, q *Queries, table string) (map[string]bool, error) {
	columns, err := qdbx.QueryColumns(ctx, q.db, table)
	if err != nil {
		return nil, err
	}
	existing := make(map[string]bool, len(columns))
	for _, column := range columns {
		existing[column.Name] = true
	}
	return existing, nil
}

func (*questBackend) AwaitSeriesRows(ctx context.Context, q *Queries, info *SeriesInfo, rows []*DataRecord) *errs.Error {
	visible := make(map[int32]map[int64]*DataRecord)
	for _, row := range rows {
		rowsByTime := visible[row.Sid]
		if rowsByTime == nil {
			rowsByTime = make(map[int64]*DataRecord)
			visible[row.Sid] = rowsByTime
		}
		rowsByTime[row.TimeMS] = row
	}
	for sid, rowsByTime := range visible {
		pending := make([]*DataRecord, 0, len(rowsByTime))
		var wantTimeMS int64
		first := true
		for timeMS, row := range rowsByTime {
			pending = append(pending, row)
			if first || timeMS > wantTimeMS {
				wantTimeMS = timeMS
				first = false
			}
		}
		if err := waitForQuestSeriesVisible(ctx, q, info, sid, wantTimeMS, pending...); err != nil {
			return err
		}
	}
	return nil
}

func (*questBackend) AwaitBarSeries(ctx context.Context, q *Queries, info *SeriesInfo, binding SeriesBinding, last *DataRecord) *errs.Error {
	return waitForQuestBarSeriesVisible(ctx, q, info, binding, last)
}

func (*questBackend) AwaitSeriesCoverage(ctx context.Context, r *dbSeriesRepo, info *SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	return awaitSeriesCoverageQuest(ctx, r, info, sid, startMS, endMS)
}

func (*questBackend) DeleteSeriesRange(ctx context.Context, r *dbSeriesRepo, q *Queries, info *SeriesInfo, binding SeriesBinding, sid int32, startMS, endMS int64) *errs.Error {
	return deleteSeriesRangeQuest(ctx, r, q, info, binding, sid, startMS, endMS)
}

func (*questBackend) SeriesRange(ctx context.Context, r *dbSeriesRepo, q *Queries, info *SeriesInfo, binding SeriesBinding, sid int32) (int64, int64, *errs.Error) {
	return seriesRangeQuest(ctx, r, q, info, binding, sid)
}
