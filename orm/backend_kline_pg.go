package orm

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// pgSeries is the K-line and series side of the pg backend.
type pgSeries struct{ *pgBackend }

// TimescaleDB implementation of SeriesDialect, KlineOps, SRangeOps and SeriesOps. Writes are visible at commit,
// so every visibility wait is a no-op.

func (*pgBackend) BarTimeColumn() string { return "time" }

func (*pgBackend) TimeMSExpr(col string) string { return col }

func (*pgBackend) TimeRangeCond(col string) string { return col + " >= $2 AND " + col + " < $3" }

func (*pgBackend) TimeRangeArg(ms int64) any { return ms }

func (*pgBackend) SeriesTimeArg(ms int64) any { return ms }

func (*pgBackend) BarTimeBound(pos int, ms int64) (string, any) {
	return fmt.Sprintf("$%d", pos), ms
}

func (*pgBackend) BarTimesSQL(table string, sid int32, startMS, stopMS int64, limit int) (string, []any) {
	return fmt.Sprintf("SELECT time FROM %s WHERE sid = $1 AND time >= $2 AND time < $3 ORDER BY time LIMIT %d",
		table, limit), []any{sid, startMS, stopMS}
}

func (*pgBackend) SidTimeRangeSQL(table, where string) string {
	return fmt.Sprintf("SELECT sid, min(time), max(time) FROM %s%s GROUP BY sid", table, where)
}

func (*pgBackend) FieldSelect(col, fieldType string) string {
	if fieldType == "json" {
		return col + "::text"
	}
	return col
}

func (*pgBackend) PushLimit() bool { return true }

func (*pgBackend) SeriesUpsertTail(binding SeriesBinding) string {
	return fmt.Sprintf(" ON CONFLICT (%s, %s) DO UPDATE SET %s",
		quoteIdent(binding.SIDColumn), quoteIdent(binding.TimeColumn), strings.Join(buildSeriesConflictAssignments(binding), ", "))
}

func (*pgBackend) MissingTableIsEmpty(err error) bool {
	return strings.Contains(err.Error(), "SQLSTATE 42P01")
}

func pgSeriesColumnType(fieldType string) string {
	switch fieldType {
	case "float":
		return "DOUBLE PRECISION"
	case "int":
		return "BIGINT"
	case "string":
		return "TEXT"
	case "bool":
		return "BOOLEAN"
	case "json":
		return "JSONB"
	default:
		return "TEXT"
	}
}

func (*pgBackend) SeriesColumnType(fieldType string) string { return pgSeriesColumnType(fieldType) }

func (b pgSeries) SeriesTableDDL(info *SeriesInfo) string {
	binding := normalizedSeriesBinding(info.Binding)
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s, PRIMARY KEY (%s, %s))",
		quoteIdent(binding.Table),
		strings.Join(seriesColumnDefs(b, binding, "BIGINT"), ", "),
		quoteIdent(binding.SIDColumn),
		quoteIdent(binding.TimeColumn),
	)
}

func (b pgSeries) AddColumnSQL(table string, field SeriesField) string {
	return addColumnSQL(b, table, field)
}

func (*pgBackend) IgnoreAddColumnError(error) bool { return false }

func (*pgBackend) ColumnNotVisible(error) bool { return false }

func (*pgBackend) SchemaTypeName(raw string) string { return strings.ToLower(strings.TrimSpace(raw)) }

func (b pgSeries) TransferColumnType(typ string, from SeriesDialect) (string, error) {
	return transferColumnType(typ, from, b)
}

func (*pgBackend) ArchiveQuestFlag() bool { return false }

func (*pgBackend) SRangesBySidSQL() string {
	return `SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data
FROM sranges
WHERE sid = $1
ORDER BY tbl, timeframe, start_ms`
}

func (*pgBackend) SRangeSidsSQL(tables []string) (string, []any) {
	predicates, args := srangeSidsPredicates(tables)
	whereClause := ""
	if len(predicates) > 0 {
		whereClause = " WHERE " + strings.Join(predicates, " OR ")
	}
	return "SELECT DISTINCT sid FROM sranges" + whereClause + " ORDER BY sid", args
}

func (*pgBackend) SRangeSummaryFrom(_ ListSeriesRangeSummariesArgs, where string) string {
	return fmt.Sprintf(`FROM sranges
  WHERE %s`, where)
}

func (*pgBackend) ZeroSRangesSQL() string {
	return `SELECT sid, tbl, timeframe
FROM sranges
WHERE has_data = true AND (stop_ms = 0 OR start_ms = 0)`
}

func (*pgBackend) GapTimeframesSQL() string {
	return `SELECT DISTINCT timeframe FROM sranges WHERE sid = $1 AND tbl = $2 AND has_data`
}

// KlineOps

func (*pgBackend) KLineTimes(q *Queries, sid int32, tf string, startMs, endMs int64) ([]int64, *errs.Error) {
	return q.getKLineTimesPg(sid, tf, startMs, endMs)
}

func (*pgBackend) KLineTimeRange(q *Queries, sid int32, tf string) (int64, int64, *errs.Error) {
	return q.getKLineTimeRangePg(sid, tf)
}

func (*pgBackend) KlineNum(q *Queries, sid int32, tf string, start, end int64) int {
	return q.getKLineNumPg(sid, tf, start, end)
}

func (*pgBackend) QueryKlinesRange(q *Queries, sid int32, tf string, startMS, endMS int64) ([]*banexg.Kline, error) {
	return q.queryOHLCVPg(sid, tf, startMS, endMS, 0, false)
}

func (*pgBackend) QuerySeriesBatch(q *Queries, fam *BarFamily, exsMap map[int32]*Instrument, tf string, fields []string,
	startMs, finishEndMS, tfMSecs int64, handle func(int32, []*DataSeries)) *errs.Error {
	return q.querySeriesBatchPg(fam, exsMap, tf, fields, startMs, finishEndMS, tfMSecs, handle)
}

func (*pgBackend) QuerySeriesRows(q *Queries, exs *Instrument, tf string, fields []string, startMs, finishEndMS int64,
	limit int, revRead, boundedReverse bool) ([]*DataSeries, string, *errs.Error) {
	return q.querySeriesRowsPg(exs, tf, fields, startMs, finishEndMS, limit, revRead, boundedReverse)
}

func (*pgBackend) QueryUnfinish(q *Queries, sid int32, tf string, barStartMS int64) (*banexg.Kline, int64, *int64, error) {
	return q.queryUnfinishPg(sid, tf, barStartMS)
}

func (*pgBackend) SetUnfinish(q *Queries, sid int32, tf string, endMS int64, bar *banexg.Kline, options KlineRuntimeOptions) *errs.Error {
	return q.setUnfinishPg(sid, tf, endMS, bar, options)
}

func (*pgBackend) PurgeKlineUn(q *Queries) *errs.Error { return q.purgeKlineUnPg() }

func (*pgBackend) DelKLineUn(ctx context.Context, q *Queries, sid int32, tf string) *errs.Error {
	return q.delKLineUnPg(ctx, sid, tf)
}

func (*pgBackend) DelistMS(q *Queries, sid int32, _ *Instrument) (int64, *errs.Error) {
	return q.getDelistMSPg(sid)
}

func (*pgBackend) AggregateBars(q *Queries, job *aggJob) *errs.Error {
	if !job.cal.Full() {
		// time_bucket cannot express session-anchored bars: aggregate in Go, as on QuestDB.
		return q.refreshAggSessionPg(job.item, job.exs, job.cal, job.aggStart, job.endMS, job.aggFrom)
	}
	saveStart, saveEnd, err := q.refreshAggPg(job.exs.BarFamily(), job.item, job.sid, job.aggStart, job.endMS, job.aggFrom, job.delistMS)
	if err != nil || saveStart == 0 || saveEnd <= saveStart {
		return err
	}
	return q.repairKlineRangeFromPhysical(job.sid, job.item.TimeFrame, saveStart, saveEnd)
}

func (*pgBackend) DelBarTableSids(q *Queries, fam *BarFamily, tf string, delSids map[int32]bool) *errs.Error {
	return q.delKLinesPgBySid(fam.Table(tf), delSids)
}

func (*pgBackend) HoleDetectionCovered(*Queries, *Instrument, string, int64, int64) bool {
	return false
}

func (*pgBackend) BeginInsert(ctx context.Context, q *Queries) (*InsertUnit, error) {
	tx, write, err := q.begin(ctx)
	if err != nil {
		return nil, err
	}
	return &InsertUnit{Write: write, tx: tx}, nil
}

func (*pgBackend) InsertRows(q *Queries, fam *BarFamily, tf string, rows []*DataSeries) (int64, *errs.Error) {
	return q.insertOHLCVRowsLocked(fam, tf, rows)
}

func (*pgBackend) InsertRowsLocked(ctx context.Context, q *Queries, fam *BarFamily, tf string, rows []*DataSeries) (int64, *errs.Error) {
	return q.insertOHLCVSeriesPgContext(ctx, fam, tf, rows)
}

func (*pgBackend) WriteCounted(failed bool) bool { return !failed }

func (*pgBackend) AwaitKlineTimestamp(context.Context, *Queries, int32, string, int64) *errs.Error {
	return nil
}

func (*pgBackend) AwaitKlineCoverage(context.Context, *Queries, int32, string, int64, int64) *errs.Error {
	return nil
}

func (*pgBackend) AwaitTableWal(context.Context, *Queries, string, string) error { return nil }

func (*pgBackend) GetInsKline(ctx context.Context, q *Queries, sid int32, tf string) (*InsKline, error) {
	return q.getInsKlinePg(ctx, sid, tf)
}

func (*pgBackend) GetAllInsKlines(ctx context.Context, q *Queries) ([]*InsKline, error) {
	return q.getAllInsKlinesPg(ctx)
}

func (*pgBackend) DelInsKline(ctx context.Context, q *Queries, sid int32, tf string, ts time.Time) error {
	return q.delInsKlinePgOwned(ctx, sid, tf, ts)
}

func (*pgBackend) InsKlineVersion(context.Context, *Queries) (time.Time, error) {
	return time.Now().UTC(), nil
}

func (*pgBackend) AddInsKline(ctx context.Context, q *Queries, arg AddInsKlineParams, ts time.Time) (time.Time, error) {
	return q.addInsKlinePg(ctx, arg, ts)
}

func (*pgBackend) RecoverPendingIns(_ context.Context, q *Queries, job *InsKline) (bool, *errs.Error) {
	return q.recoverPendingInsPg(job)
}

func (*pgBackend) InsertGrace(*Queries) time.Duration { return 0 }

func (*pgBackend) CheckInsertOwnerExit(ctx context.Context, q *Queries, sid int32, tf string) *errs.Error {
	item, err := q.GetInsKline(ctx, sid, tf)
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if item != nil {
		return errs.NewMsg(core.ErrRunTime, "kline insert owner exited; pending recovery sid=%d tf=%s", sid, tf)
	}
	return nil
}

func (b pgSeries) DownloadSession(ctx context.Context, sess *Queries) (*Queries, func(), *errs.Error) {
	if sess != nil {
		return sess, nil, nil
	}
	q, conn, err := b.s.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return q, conn.Release, nil
}

func (*pgBackend) ConfirmBarEnrichGap(context.Context, *Queries, int32, string, string, int64, int64, bool) *errs.Error {
	return nil
}

func (*pgBackend) ConfirmBarEnrichGaps(context.Context, *Queries, *barBatchEnricher) {}

func (*pgBackend) AwaitBarColumns(ctx context.Context, _ *Queries, check func() (bool, error), table string, sid int32, fromMS, toMS int64) *errs.Error {
	ok, err := check()
	if err != nil {
		return NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		return errs.NewMsg(core.ErrDbExecFail, "bar column update not stored: table=%s sid=%d start=%d end=%d",
			table, sid, fromMS, toMS)
	}
	return nil
}

func (*pgBackend) TableColumns(ctx context.Context, q *Queries, table string) ([]ColumnInfo, error) {
	rows, err := q.db.Query(ctx, `SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), NOT a.attnotnull FROM pg_catalog.pg_attribute a WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum`, table)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []ColumnInfo
	for rows.Next() {
		var c ColumnInfo
		var nullable bool
		if err := rows.Scan(&c.Name, &c.Type, &nullable); err != nil {
			return nil, err
		}
		c.Nullability = "not-null"
		if nullable {
			c.Nullability = "nullable"
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

func (*pgBackend) PhysicalManifestSupport() *errs.Error { return nil }

func (b pgSeries) EnsureCompression(ctx context.Context) *errs.Error {
	return ensureTimescaleCompressionWithPool(ctx, b.s.Pool())
}

// SRangeOps

func (*pgBackend) ListSRanges(ctx context.Context, q *Queries, sid int32, table, tf string, startMs, stopMs int64) ([]*SRange, error) {
	return q.listSRangesPg(ctx, sid, table, tf, startMs, stopMs)
}

func (*pgBackend) CoveredRanges(ctx context.Context, q *Queries, sid int32, table, tf string, startMs, stopMs int64) ([]MSRange, error) {
	return q.getCoveredRangesPg(ctx, sid, table, tf, startMs, stopMs)
}

func (*pgBackend) UpdateSRanges(ctx context.Context, q *Queries, sid int32, table, tf string, startMs, stopMs int64, hasData bool) error {
	return q.UpdateSRangesPg(ctx, sid, table, tf, startMs, stopMs, hasData)
}

func (*pgBackend) UpdateSRangesWithHoles(ctx context.Context, q *Queries, sid int32, table, tf string, startMs, stopMs int64, holes []MSRange) error {
	return q.UpdateSRangesWithHolesPg(ctx, sid, table, tf, startMs, stopMs, holes)
}

func (*pgBackend) DelKInfo(ctx context.Context, q *Queries, sid int32, table, tf string) *errs.Error {
	if err := q.delKInfoPg(ctx, sid, table, tf); err != nil {
		return NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (*pgBackend) GetKlineRange(ctx context.Context, q *Queries, sid int32, table, tf string) (int64, int64) {
	return q.getKlineRangePg(ctx, sid, table, tf)
}

func (*pgBackend) BarTableRanges(ctx context.Context, q *Queries, sids []int32, table, tf string) map[int32][2]int64 {
	return q.getKlineRangesPg(ctx, sids, table, tf)
}

func (*pgBackend) SRangeLock(*Queries) func() { return func() {} }

func (*pgBackend) SRangeWritten(*Queries, int32, string, string) bool { return false }

func (*pgBackend) RepairMissingPartition(context.Context, *Queries, error, string) (bool, error) {
	return false, nil
}

// SeriesOps

func (*pgBackend) SeriesCoverage(context.Context, *Queries, int32, string, string, int64, int64) ([]MSRange, bool, error) {
	return nil, true, nil
}

func (*pgBackend) ExistingColumns(context.Context, *Queries, string) (map[string]bool, error) {
	return nil, nil
}

func (*pgBackend) AwaitSeriesRows(context.Context, *Queries, *SeriesInfo, []*DataRecord) *errs.Error {
	return nil
}

func (*pgBackend) AwaitBarSeries(context.Context, *Queries, *SeriesInfo, SeriesBinding, *DataRecord) *errs.Error {
	return nil
}

func (*pgBackend) AwaitSeriesCoverage(context.Context, *dbSeriesRepo, *SeriesInfo, int32, int64, int64) *errs.Error {
	return nil
}

func (*pgBackend) DeleteSeriesRange(ctx context.Context, _ *dbSeriesRepo, q *Queries, info *SeriesInfo, binding SeriesBinding, sid int32, startMS, endMS int64) *errs.Error {
	return deleteSeriesRangePg(ctx, q, info, binding, sid, startMS, endMS)
}

func (*pgBackend) SeriesRange(ctx context.Context, _ *dbSeriesRepo, q *Queries, info *SeriesInfo, binding SeriesBinding, sid int32) (int64, int64, *errs.Error) {
	return seriesRangePg(ctx, q, info, binding, sid)
}
