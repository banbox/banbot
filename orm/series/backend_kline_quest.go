package series

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// questSeries is the K-line and series side of the quest backend.
type questSeries struct{ *storage.QuestBackend }

func (questSeries) BarTimeColumn() string { return "ts" }

func (questSeries) TimeMSExpr(col string) string { return "cast(" + col + " as long)/1000" }

func (questSeries) TimeRangeCond(col string) string {
	return "cast(" + col + " as long) >= $2 AND cast(" + col + " as long) < $3"
}

func (questSeries) TimeRangeArg(ms int64) any { return ms * 1000 }

func (questSeries) SeriesTimeArg(ms int64) any { return time.UnixMilli(ms).UTC() }

func (questSeries) BarTimeBound(pos int, ms int64) (string, any) {
	return fmt.Sprintf("cast($%d as timestamp)", pos), ms * 1000
}

func (questSeries) BarTimesSQL(table string, sid int32, startMS, stopMS int64, limit int) (string, []any) {
	return fmt.Sprintf("SELECT cast(ts as long)/1000 FROM %s WHERE sid = $1 AND ts >= cast($2 as timestamp) AND ts < cast($3 as timestamp) ORDER BY ts LIMIT %d",
		table, limit), []any{sid, startMS * 1000, min(stopMS, barMaxTimeMS) * 1000}
}

func (questSeries) SidTimeRangeSQL(table, where string) string {
	return fmt.Sprintf("select sid,min(cast(ts as long)/1000),max(cast(ts as long)/1000) from %s%s group by sid", table, where)
}

func (questSeries) FieldSelect(col, _ string) string { return col }

func (questSeries) PushLimit() bool { return false }

func (questSeries) SeriesUpsertTail(orm.SeriesBinding) string { return "" }

func (questSeries) MissingTableIsEmpty(error) bool { return false }

func (questSeries) SeriesColumnType(fieldType string) string {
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

func (b questSeries) SeriesTableDDL(info *orm.SeriesInfo) string {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s) timestamp(%s) PARTITION BY %s WAL DEDUP UPSERT KEYS(%s, %s)",
		storage.QuoteIdent(binding.Table),
		strings.Join(seriesColumnDefs(b, binding, "TIMESTAMP"), ", "),
		storage.QuoteIdent(binding.TimeColumn),
		seriesQuestPartitionBy(info.TimeFrame),
		storage.QuoteIdent(binding.SIDColumn),
		storage.QuoteIdent(binding.TimeColumn),
	)
}

func (b questSeries) AddColumnSQL(table string, field orm.SeriesField) string {
	return addColumnSQL(b, table, field)
}

func (questSeries) IgnoreAddColumnError(err error) bool {
	return storage.IsQuestDuplicateColumnErr(err) || isQuestAddColumnNoopErr(err)
}

func (questSeries) ColumnNotVisible(err error) bool { return isQuestColumnNotVisibleErr(err) }

func (questSeries) SchemaTypeName(raw string) string {
	return strings.ToUpper(strings.TrimSpace(raw))
}

func (b questSeries) TransferColumnType(typ string, from SeriesDialect) (string, error) {
	return transferColumnType(typ, from, b)
}

func (questSeries) ArchiveQuestFlag() bool { return true }

func (questSeries) SRangesBySidSQL() string {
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

func (questSeries) SRangeSidsSQL(tables []string) (string, []any) {
	predicates, args := orm.SrangeSidsPredicates(tables)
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

// PageSQL: QuestDB pages with LIMIT lo, hi and has no OFFSET keyword.
func (questSeries) PageSQL(_, offset, limit int) (string, []any) {
	offset = max(offset, 0)
	return fmt.Sprintf("LIMIT %d, %d", offset, offset+limit), nil
}

func (questSeries) SRangeSegmentsFrom(keyWhere, where string) string {
	return fmt.Sprintf(`FROM (
    SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data, is_deleted
    FROM sranges_q LATEST BY sid, tbl, timeframe, start_ms
    WHERE %s
  )
  WHERE coalesce(is_deleted, false) = false AND %s`, keyWhere, where)
}

func (questSeries) SRangeSummaryFrom(args ListSeriesRangeSummariesArgs, where string) string {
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

func (questSeries) ZeroSRangesSQL() string {
	return `SELECT sid, tbl, timeframe
FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms)
WHERE has_data = true AND coalesce(is_deleted, false) = false AND (stop_ms = 0 OR start_ms = 0)`
}

func (questSeries) GapTimeframesSQL() string {
	return `SELECT DISTINCT timeframe FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms WHERE sid = $1 AND tbl = $2)
WHERE coalesce(is_deleted, false) = false AND has_data = true`
}

func (questSeries) KLineTimes(ctx context.Context, q *storage.Queries, sid int32, tf string, startMs, endMs int64) ([]int64, *errs.Error) {
	return On(q).getKLineTimesQuest(ctx, sid, tf, startMs, endMs)
}

func (questSeries) KLineTimeRange(ctx context.Context, q *storage.Queries, sid int32, tf string) (int64, int64, *errs.Error) {
	return On(q).getKLineTimeRangeQuest(ctx, sid, tf)
}

func (questSeries) KlineNum(ctx context.Context, q *storage.Queries, sid int32, tf string, start, end int64) int {
	return On(q).getKlineNumQuest(ctx, sid, tf, start, end)
}

func (questSeries) QueryKlinesRange(ctx context.Context, q *storage.Queries, sid int32, tf string, startMS, endMS int64) ([]*banexg.Kline, error) {
	return queryKlinesRangeQuest(ctx, q, sid, tf, startMS, endMS)
}

func (questSeries) QuerySeriesBatch(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, exsMap map[int32]*orm.Instrument, tf string, fields []string,
	startMs, finishEndMS, tfMSecs int64, handle func(int32, []*orm.DataSeries)) *errs.Error {
	return On(q).querySeriesBatchQuest(ctx, fam, exsMap, tf, fields, startMs, finishEndMS, tfMSecs, handle)
}

func (questSeries) QuerySeriesRows(ctx context.Context, q *storage.Queries, exs *orm.Instrument, tf string, fields []string, startMs, finishEndMS int64,
	limit int, revRead, boundedReverse bool) ([]*orm.DataSeries, string, *errs.Error) {
	return On(q).querySeriesRowsQuest(ctx, exs, tf, fields, startMs, finishEndMS, limit, revRead, boundedReverse)
}

func (questSeries) QueryUnfinish(ctx context.Context, q *storage.Queries, sid int32, tf string, barStartMS int64) (*banexg.Kline, int64, *int64, error) {
	return On(q).queryUnfinishQuest(ctx, sid, tf, barStartMS)
}

func (questSeries) SetUnfinish(ctx context.Context, q *storage.Queries, sid int32, tf string, endMS int64, bar *banexg.Kline, options storage.KlineRuntimeOptions) *errs.Error {
	return On(q).setUnfinishQuest(ctx, sid, tf, endMS, bar, options)
}

func (questSeries) PurgeKlineUn(ctx context.Context, q *storage.Queries) *errs.Error {
	return On(q).purgeKlineUnQuest(ctx)
}

func (questSeries) DelKLineUn(ctx context.Context, q *storage.Queries, sid int32, tf string) *errs.Error {
	return On(q).delKLineUnQuest(ctx, sid, tf)
}

func (questSeries) DelistMS(ctx context.Context, _ *storage.Queries, _ int32, exs *orm.Instrument) (int64, *errs.Error) {
	if exs != nil {
		return exs.DelistMs, nil
	}
	return 0, nil
}

func (questSeries) AggregateBars(ctx context.Context, q *storage.Queries, job *aggJob) *errs.Error {
	return On(q).refreshAggQuest(ctx, job)
}

func (questSeries) DelBarTableSids(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, delSids map[int32]bool) *errs.Error {
	return On(q).delBarTableSidsQuest(ctx, fam, tf, delSids)
}

func (questSeries) HoleDetectionCovered(q *storage.Queries, exs *orm.Instrument, tf string, startMS, endMS int64) bool {
	cachedTrue := On(q).cachedSRanges(exs.ID, exs.BarTable(tf), tf)
	if len(cachedTrue) == 0 {
		return false
	}
	return len(orm.SubtractMSRanges(orm.MSRange{Start: startMS, Stop: endMS}, cachedTrue)) == 0
}

func (questSeries) BeginInsert(_ context.Context, q *storage.Queries) (*InsertUnit, error) {
	return &InsertUnit{Write: q}, nil
}

func (questSeries) InsertRows(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, rows []*orm.DataSeries) (int64, *errs.Error) {
	return On(q).insertOHLCVRowsLeased(ctx, fam, tf, rows)
}

func (questSeries) InsertRowsLocked(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, rows []*orm.DataSeries) (int64, *errs.Error) {
	return On(q).insertOHLCVRowsLockedQuest(ctx, fam, tf, rows)
}

func (questSeries) WriteCounted(bool) bool { return true }

func (questSeries) AwaitKlineTimestamp(ctx context.Context, q *storage.Queries, sid int32, tf string, timeMS int64) *errs.Error {
	return waitForQuestKlineTimestampVisible(ctx, q, sid, tf, timeMS)
}

func (questSeries) AwaitKlineCoverage(ctx context.Context, q *storage.Queries, sid int32, tf string, startMS, endMS int64) *errs.Error {
	return waitForQuestKlineCoverageVisible(ctx, q, sid, tf, startMS, endMS)
}

func (questSeries) AwaitTableWal(ctx context.Context, q *storage.Queries, table, what string) error {
	return storage.WaitForQuestWalApplied(ctx, q, table, what)
}

func (questSeries) GetInsKline(ctx context.Context, q *storage.Queries, sid int32, tf string) (*orm.InsKline, error) {
	return On(q).getInsKlineQuest(ctx, sid, tf)
}

func (questSeries) GetAllInsKlines(ctx context.Context, q *storage.Queries) ([]*orm.InsKline, error) {
	return On(q).getAllInsKlinesQuest(ctx)
}

func (questSeries) DelInsKline(ctx context.Context, q *storage.Queries, sid int32, tf string, ts time.Time) error {
	return On(q).delInsKlineQuest(ctx, sid, tf, ts)
}

func (questSeries) InsKlineVersion(ctx context.Context, q *storage.Queries) (time.Time, error) {
	return q.ReserveMetadataVersions(ctx, "ins_kline_q", 1, time.Time{})
}

func (questSeries) AddInsKline(ctx context.Context, q *storage.Queries, arg AddInsKlineParams, ts time.Time) (time.Time, error) {
	return On(q).addInsKlineQuest(ctx, arg, ts)
}

func (questSeries) InsertGrace(q *storage.Queries) time.Duration {
	// QuestDB may take longer to publish sranges_q while many historical K-line batches are written
	// concurrently: the grace absorbs that WAL backlog, callers still validate the physical rows.
	return q.Store.Visibility().Grace().Timeout
}

func (b questSeries) DownloadSession(_ context.Context, sess *storage.Queries) (*storage.Queries, func(), *errs.Error) {
	if sess == nil {
		// A historical download can wait minutes for an exchange Retry-After.
		// Do not hold one QuestDB connection across that external wait; the
		// pool-backed session lets each DB operation acquire a live connection.
		return b.S.NewQueries(b.S.Pool()), nil, nil
	}
	// Use the pool as DBTX so each operation acquires its own connection and recursive retries do not
	// accumulate leases.
	if pool := sess.Store.Pool(); pool != nil {
		sess = storage.NewWithStorage(pool, sess.Store)
	}
	return sess, nil, nil
}

func (questSeries) ConfirmBarEnrichGap(ctx context.Context, q *storage.Queries, sid int32, tf, kind string, startMS, stopMS int64, pending bool) *errs.Error {
	return confirmBarEnrichGapQuest(ctx, q, sid, tf, kind, startMS, stopMS, pending)
}

func (questSeries) ConfirmBarEnrichGaps(ctx context.Context, q *storage.Queries, b *barBatchEnricher) {
	On(q).confirmBarEnrichGapsQuest(ctx, b)
}

func (questSeries) AwaitBarColumns(ctx context.Context, q *storage.Queries, check func() (bool, error), table string, sid int32, fromMS, toMS int64) *errs.Error {
	ok, err := q.WaitGrace(ctx, check)
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		return orm.NotVisibleTimeoutErr("questdb bar column update not visible before timeout: table=%s sid=%d start=%d end=%d",
			table, sid, fromMS, toMS)
	}
	return nil
}

func (questSeries) TableColumns(ctx context.Context, q *storage.Queries, table string) ([]ColumnInfo, error) {
	columns, err := qdbx.QueryColumns(ctx, q.DB, table)
	if err != nil {
		return nil, err
	}
	out := make([]ColumnInfo, len(columns))
	for i, c := range columns {
		out[i] = ColumnInfo{Name: c.Name, Type: c.Type}
	}
	return out, nil
}

func (questSeries) PhysicalManifestSupport() *errs.Error {
	return errs.NewMsg(errs.CodeNotSupport, "physical K-line manifest currently requires TimescaleDB")
}

func (questSeries) EnsureCompression(context.Context) *errs.Error { return nil }

func (questSeries) ListSRanges(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64) ([]*orm.SRange, error) {
	return On(q).listSRangesQuest(ctx, sid, table, tf, startMs, stopMs)
}

func (questSeries) CoveredRanges(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64) ([]orm.MSRange, error) {
	return On(q).coveredRangesQuest(ctx, sid, table, tf, startMs, stopMs)
}

func (questSeries) UpdateSRanges(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64, hasData bool) error {
	return On(q).updateSRangesQuest(ctx, sid, table, tf, startMs, stopMs, hasData)
}

func (questSeries) UpdateSRangesWithHoles(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64, holes []orm.MSRange) error {
	return On(q).updateSRangesWithHolesQuest(ctx, sid, table, tf, startMs, stopMs, holes)
}

func (questSeries) DelKInfo(ctx context.Context, q *storage.Queries, sid int32, table, tf string) *errs.Error {
	return On(q).delKInfoQuest(ctx, sid, table, tf)
}

func (questSeries) GetKlineRange(ctx context.Context, q *storage.Queries, sid int32, table, tf string) (int64, int64) {
	return On(q).getKlineRangeQuest(ctx, sid, table, tf)
}

func (questSeries) BarTableRanges(ctx context.Context, q *storage.Queries, sids []int32, table, tf string) map[int32][2]int64 {
	return On(q).barTableRangesQuest(ctx, sids, table, tf)
}

func (questSeries) SRangeLock(ctx context.Context, q *storage.Queries) (func(), error) {
	return q.Store.LockCompactTableRead(ctx, "sranges_q")
}

func (questSeries) SRangeWritten(q *storage.Queries, sid int32, table, tf string) bool {
	return len(On(q).cachedSRanges(sid, table, tf)) > 0
}

func (questSeries) RepairMissingPartition(ctx context.Context, q *storage.Queries, err error, reason string) (bool, error) {
	repair := storage.ParseQuestDBMissingPartitionRepair(err)
	if repair == nil {
		return false, nil
	}
	log.Warn("repairing questdb missing partition",
		zap.String("table", repair.Table),
		zap.String("partition", repair.Partition),
		zap.String("reason", reason),
		zap.Error(err))
	_, execErr := q.DB.Exec(ctx, repair.SQL())
	if execErr != nil {
		return false, execErr
	}
	return true, nil
}

func (questSeries) SeriesCoverage(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMS, endMS int64) ([]orm.MSRange, bool, error) {
	covered, err := On(q).GetCoveredRanges(ctx, sid, table, tf, startMS, endMS)
	if err != nil {
		return nil, false, err
	}
	return covered, len(covered) > 0, nil
}

func (questSeries) ExistingColumns(ctx context.Context, q *storage.Queries, table string) (map[string]bool, error) {
	columns, err := qdbx.QueryColumns(ctx, q.DB, table)
	if err != nil {
		return nil, err
	}
	existing := make(map[string]bool, len(columns))
	for _, column := range columns {
		existing[column.Name] = true
	}
	return existing, nil
}

func (questSeries) AwaitSeriesRows(ctx context.Context, q *storage.Queries, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	visible := make(map[int32]map[int64]*orm.DataRecord)
	for _, row := range rows {
		rowsByTime := visible[row.Sid]
		if rowsByTime == nil {
			rowsByTime = make(map[int64]*orm.DataRecord)
			visible[row.Sid] = rowsByTime
		}
		rowsByTime[row.TimeMS] = row
	}
	for sid, rowsByTime := range visible {
		pending := make([]*orm.DataRecord, 0, len(rowsByTime))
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

func (questSeries) AwaitBarSeries(ctx context.Context, q *storage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, last *orm.DataRecord) *errs.Error {
	return waitForQuestBarSeriesVisible(ctx, q, info, binding, last)
}

func (questSeries) AwaitSeriesCoverage(ctx context.Context, r *dbSeriesRepo, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	return awaitSeriesCoverageQuest(ctx, r, info, sid, startMS, endMS)
}

func (questSeries) DeleteSeriesRange(ctx context.Context, r *dbSeriesRepo, q *storage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32, startMS, endMS int64) *errs.Error {
	return deleteSeriesRangeQuest(ctx, r, q, info, binding, sid, startMS, endMS)
}

func (questSeries) SeriesRange(ctx context.Context, r *dbSeriesRepo, q *storage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32) (int64, int64, *errs.Error) {
	return seriesRangeQuest(ctx, r, q, info, binding, sid)
}
