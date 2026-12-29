package series

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// pgSeries is the K-line and series side of the pg backend.
type pgSeries struct{ *storage.PgBackend }

func (pgSeries) BarTimeColumn() string { return "time" }

func (pgSeries) TimeMSExpr(col string) string { return col }

func (pgSeries) TimeRangeCond(col string) string { return col + " >= $2 AND " + col + " < $3" }

func (pgSeries) TimeRangeArg(ms int64) any { return ms }

func (pgSeries) SeriesTimeArg(ms int64) any { return ms }

func (pgSeries) BarTimeBound(pos int, ms int64) (string, any) {
	return fmt.Sprintf("$%d", pos), ms
}

func (pgSeries) BarTimesSQL(table string, sid int32, startMS, stopMS int64, limit int) (string, []any) {
	return fmt.Sprintf("SELECT time FROM %s WHERE sid = $1 AND time >= $2 AND time < $3 ORDER BY time LIMIT %d",
		table, limit), []any{sid, startMS, stopMS}
}

func (pgSeries) SidTimeRangeSQL(table, where string) string {
	return fmt.Sprintf("SELECT sid, min(time), max(time) FROM %s%s GROUP BY sid", table, where)
}

func (pgSeries) FieldSelect(col, fieldType string) string {
	if fieldType == "json" {
		return col + "::text"
	}
	return col
}

func (pgSeries) PushLimit() bool { return true }

func (pgSeries) SeriesUpsertTail(binding orm.SeriesBinding) string {
	return fmt.Sprintf(" ON CONFLICT (%s, %s) DO UPDATE SET %s",
		storage.QuoteIdent(binding.SIDColumn), storage.QuoteIdent(binding.TimeColumn), strings.Join(buildSeriesConflictAssignments(binding), ", "))
}

func (pgSeries) MissingTableIsEmpty(err error) bool {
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

func (pgSeries) SeriesColumnType(fieldType string) string { return pgSeriesColumnType(fieldType) }

func (b pgSeries) SeriesTableDDL(info *orm.SeriesInfo) string {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	return fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s, PRIMARY KEY (%s, %s))",
		storage.QuoteIdent(binding.Table),
		strings.Join(seriesColumnDefs(b, binding, "BIGINT"), ", "),
		storage.QuoteIdent(binding.SIDColumn),
		storage.QuoteIdent(binding.TimeColumn),
	)
}

func (b pgSeries) AddColumnSQL(table string, field orm.SeriesField) string {
	return addColumnSQL(b, table, field)
}

func (pgSeries) IgnoreAddColumnError(error) bool { return false }

func (pgSeries) ColumnNotVisible(error) bool { return false }

func (pgSeries) SchemaTypeName(raw string) string { return strings.ToLower(strings.TrimSpace(raw)) }

func (b pgSeries) TransferColumnType(typ string, from SeriesDialect) (string, error) {
	return transferColumnType(typ, from, b)
}

func (pgSeries) ArchiveQuestFlag() bool { return false }

func (pgSeries) SRangesBySidSQL() string {
	return `SELECT sid, tbl, timeframe, start_ms, stop_ms, has_data
FROM sranges
WHERE sid = $1
ORDER BY tbl, timeframe, start_ms`
}

func (pgSeries) SRangeSidsSQL(tables []string) (string, []any) {
	predicates, args := orm.SrangeSidsPredicates(tables)
	whereClause := ""
	if len(predicates) > 0 {
		whereClause = " WHERE " + strings.Join(predicates, " OR ")
	}
	return "SELECT DISTINCT sid FROM sranges" + whereClause + " ORDER BY sid", args
}

func (pgSeries) PageSQL(nparams, offset, limit int) (string, []any) {
	return fmt.Sprintf("OFFSET $%d LIMIT $%d", nparams+1, nparams+2), []any{offset, limit}
}

func (pgSeries) SRangeSegmentsFrom(_, where string) string {
	return "FROM sranges\n  WHERE " + where
}

func (pgSeries) SRangeSummaryFrom(_ ListSeriesRangeSummariesArgs, where string) string {
	return fmt.Sprintf(`FROM sranges
  WHERE %s`, where)
}

func (pgSeries) ZeroSRangesSQL() string {
	return `SELECT sid, tbl, timeframe
FROM sranges
WHERE has_data = true AND (stop_ms = 0 OR start_ms = 0)`
}

func (pgSeries) GapTimeframesSQL() string {
	return `SELECT DISTINCT timeframe FROM sranges WHERE sid = $1 AND tbl = $2 AND has_data`
}

func (pgSeries) KLineTimes(ctx context.Context, q *storage.Queries, sid int32, tf string, startMs, endMs int64) ([]int64, *errs.Error) {
	return On(q).getKLineTimesPg(ctx, sid, tf, startMs, endMs)
}

func (pgSeries) KLineTimeRange(ctx context.Context, q *storage.Queries, sid int32, tf string) (int64, int64, *errs.Error) {
	return On(q).getKLineTimeRangePg(ctx, sid, tf)
}

func (pgSeries) KlineNum(ctx context.Context, q *storage.Queries, sid int32, tf string, start, end int64) int {
	return On(q).getKLineNumPg(ctx, sid, tf, start, end)
}

func (pgSeries) QueryKlinesRange(ctx context.Context, q *storage.Queries, sid int32, tf string, startMS, endMS int64) ([]*banexg.Kline, error) {
	return On(q).queryOHLCVPg(ctx, sid, tf, startMS, endMS, 0, false)
}

func (pgSeries) QuerySeriesBatch(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, exsMap map[int32]*orm.Instrument, tf string, fields []string,
	startMs, finishEndMS, tfMSecs int64, handle func(int32, []*orm.DataSeries)) *errs.Error {
	return On(q).querySeriesBatchPg(ctx, fam, exsMap, tf, fields, startMs, finishEndMS, tfMSecs, handle)
}

func (pgSeries) QuerySeriesRows(ctx context.Context, q *storage.Queries, exs *orm.Instrument, tf string, fields []string, startMs, finishEndMS int64,
	limit int, revRead, boundedReverse bool) ([]*orm.DataSeries, string, *errs.Error) {
	return On(q).querySeriesRowsPg(ctx, exs, tf, fields, startMs, finishEndMS, limit, revRead, boundedReverse)
}

func (pgSeries) QueryUnfinish(ctx context.Context, q *storage.Queries, sid int32, tf string, barStartMS int64) (*banexg.Kline, int64, *int64, error) {
	return On(q).queryUnfinishPg(ctx, sid, tf, barStartMS)
}

func (pgSeries) SetUnfinish(ctx context.Context, q *storage.Queries, sid int32, tf string, endMS int64, bar *banexg.Kline, options storage.KlineRuntimeOptions) *errs.Error {
	return On(q).setUnfinishPg(ctx, sid, tf, endMS, bar, options)
}

func (pgSeries) PurgeKlineUn(ctx context.Context, q *storage.Queries) *errs.Error {
	return On(q).purgeKlineUnPg(ctx)
}

func (pgSeries) DelKLineUn(ctx context.Context, q *storage.Queries, sid int32, tf string) *errs.Error {
	return On(q).delKLineUnPg(ctx, sid, tf)
}

func (pgSeries) DelistMS(ctx context.Context, q *storage.Queries, sid int32, _ *orm.Instrument) (int64, *errs.Error) {
	return On(q).getDelistMSPg(ctx, sid)
}

func (pgSeries) AggregateBars(ctx context.Context, q *storage.Queries, job *aggJob) *errs.Error {
	extras, _, extraErr := On(q).pgKlineExtras(ctx, job.exs.BarFamily(), job.exs.BarFamily().Table(job.aggFrom))
	if extraErr != nil {
		return extraErr
	}
	if !job.cal.Full() || len(extras) > 0 {
		// time_bucket cannot express session-anchored bars, and SQL cannot express the aggregation rules of
		// arbitrary extension columns: aggregate in Go, as on QuestDB.
		return On(q).refreshAggSessionPg(ctx, job.item, job.exs, job.cal, job.aggStart, job.endMS, job.aggFrom, job.delistMS)
	}
	// Only the buckets the source holds rows for are rebuilt. A bucket without any source row, or only partly
	// fetched, proves nothing about the stored bar of job.item (it may have been downloaded directly): it is
	// neither removed nor recorded as a gap.
	runs, incomplete, err := On(q).aggSourceRunsPg(ctx, job)
	if err != nil {
		return err
	}
	unknown, err := On(q).unknownAggBuckets(ctx, job, incomplete)
	if err != nil {
		return err
	}
	runs = splitAggRuns(runs, incomplete, unknown, job.item.MSecs)
	for _, run := range runs {
		saveStart, saveEnd, err := On(q).refreshAggPg(ctx, job.exs.BarFamily(), job.item, job.sid, run[0], run[1], job.aggFrom)
		if err != nil {
			return err
		}
		if saveStart == 0 || saveEnd <= saveStart {
			continue
		}
		if err = On(q).RepairKlineRangeFromPhysical(ctx, job.sid, job.item.TimeFrame, saveStart, saveEnd); err != nil {
			return err
		}
	}
	return nil
}

func (pgSeries) DelBarTableSids(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, delSids map[int32]bool) *errs.Error {
	return On(q).delKLinesPgBySid(ctx, fam.Table(tf), delSids)
}

func (pgSeries) HoleDetectionCovered(*storage.Queries, *orm.Instrument, string, int64, int64) bool {
	return false
}

func (pgSeries) BeginInsert(ctx context.Context, q *storage.Queries) (*InsertUnit, error) {
	tx, write, err := q.Begin(ctx)
	if err != nil {
		return nil, err
	}
	return &InsertUnit{Write: write, tx: tx}, nil
}

func (pgSeries) InsertRows(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, rows []*orm.DataSeries) (int64, *errs.Error) {
	return On(q).insertOHLCVRowsLocked(ctx, fam, tf, rows)
}

func (pgSeries) InsertRowsLocked(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, rows []*orm.DataSeries) (int64, *errs.Error) {
	return On(q).insertOHLCVSeriesPgContext(ctx, fam, tf, rows)
}

func (pgSeries) WriteCounted(failed bool) bool { return !failed }

func (pgSeries) AwaitKlineTimestamp(context.Context, *storage.Queries, int32, string, int64) *errs.Error {
	return nil
}

func (pgSeries) AwaitKlineCoverage(context.Context, *storage.Queries, int32, string, int64, int64) *errs.Error {
	return nil
}

func (pgSeries) AwaitTableWal(context.Context, *storage.Queries, string, string) error { return nil }

func (pgSeries) GetInsKline(ctx context.Context, q *storage.Queries, sid int32, tf string) (*orm.InsKline, error) {
	return On(q).getInsKlinePg(ctx, sid, tf)
}

func (pgSeries) GetAllInsKlines(ctx context.Context, q *storage.Queries) ([]*orm.InsKline, error) {
	return On(q).getAllInsKlinesPg(ctx)
}

func (pgSeries) DelInsKline(ctx context.Context, q *storage.Queries, sid int32, tf string, ts time.Time) error {
	return On(q).delInsKlinePgOwned(ctx, sid, tf, ts)
}

func (pgSeries) InsKlineVersion(context.Context, *storage.Queries) (time.Time, error) {
	return time.Now().UTC(), nil
}

func (pgSeries) AddInsKline(ctx context.Context, q *storage.Queries, arg AddInsKlineParams, ts time.Time) (time.Time, error) {
	return On(q).addInsKlinePg(ctx, arg, ts)
}

func (pgSeries) InsertGrace(*storage.Queries) time.Duration { return 0 }

func (b pgSeries) DownloadSession(ctx context.Context, sess *storage.Queries) (*storage.Queries, func(), *errs.Error) {
	if sess != nil {
		return sess, nil, nil
	}
	q, conn, err := b.S.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return q, conn.Release, nil
}

func (pgSeries) ConfirmBarEnrichGap(context.Context, *storage.Queries, int32, string, string, int64, int64, bool) *errs.Error {
	return nil
}

func (pgSeries) ConfirmBarEnrichGaps(context.Context, *storage.Queries, *barBatchEnricher) {}

func (pgSeries) AwaitBarColumns(ctx context.Context, _ *storage.Queries, check func() (bool, error), table string, sid int32, fromMS, toMS int64) *errs.Error {
	ok, err := check()
	if err != nil {
		return storage.NewDbErr(core.ErrDbReadFail, err)
	}
	if !ok {
		return errs.NewMsg(core.ErrDbExecFail, "bar column update not stored: table=%s sid=%d start=%d end=%d",
			table, sid, fromMS, toMS)
	}
	return nil
}

func (pgSeries) TableColumns(ctx context.Context, q *storage.Queries, table string) ([]ColumnInfo, error) {
	rows, err := q.DB.Query(ctx, `SELECT a.attname, pg_catalog.format_type(a.atttypid, a.atttypmod), NOT a.attnotnull FROM pg_catalog.pg_attribute a WHERE a.attrelid = to_regclass($1) AND a.attnum > 0 AND NOT a.attisdropped ORDER BY a.attnum`, table)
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

func (pgSeries) PhysicalManifestSupport() *errs.Error { return nil }

func (b pgSeries) EnsureCompression(ctx context.Context) *errs.Error {
	if b.S.ReadOnly() {
		return storage.NewDbErr(core.ErrDbExecFail, orm.ReadOnlyErr("ensure compression"))
	}
	return storage.EnsureTimescaleCompressionWithPool(ctx, b.S.Pool())
}

func (pgSeries) ListSRanges(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64) ([]*orm.SRange, error) {
	return On(q).listSRangesPg(ctx, sid, table, tf, startMs, stopMs)
}

func (pgSeries) CoveredRanges(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64) ([]orm.MSRange, error) {
	return On(q).getCoveredRangesPg(ctx, sid, table, tf, startMs, stopMs)
}

func (pgSeries) UpdateSRanges(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64, hasData bool) error {
	return On(q).UpdateSRangesPg(ctx, sid, table, tf, startMs, stopMs, hasData)
}

func (pgSeries) UpdateSRangesWithHoles(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64, holes []orm.MSRange) error {
	return On(q).UpdateSRangesWithHolesPg(ctx, sid, table, tf, startMs, stopMs, holes)
}

func (pgSeries) DelKInfo(ctx context.Context, q *storage.Queries, sid int32, table, tf string) *errs.Error {
	if err := On(q).delKInfoPg(ctx, sid, table, tf); err != nil {
		return storage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (pgSeries) GetKlineRange(ctx context.Context, q *storage.Queries, sid int32, table, tf string) (int64, int64) {
	return On(q).getKlineRangePg(ctx, sid, table, tf)
}

func (pgSeries) BarTableRanges(ctx context.Context, q *storage.Queries, sids []int32, table, tf string) map[int32][2]int64 {
	return On(q).getKlineRangesPg(ctx, sids, table, tf)
}

func (pgSeries) SRangeLock(context.Context, *storage.Queries) (func(), error) {
	return func() {}, nil
}

func (pgSeries) SRangeWritten(*storage.Queries, int32, string, string) bool { return false }

func (pgSeries) RepairMissingPartition(context.Context, *storage.Queries, error, string) (bool, error) {
	return false, nil
}

func (pgSeries) SeriesCoverage(context.Context, *storage.Queries, int32, string, string, int64, int64) ([]orm.MSRange, bool, error) {
	return nil, true, nil
}

func (pgSeries) ExistingColumns(context.Context, *storage.Queries, string) (map[string]bool, error) {
	return nil, nil
}

func (pgSeries) AwaitSeriesRows(context.Context, *storage.Queries, *orm.SeriesInfo, []*orm.DataRecord) *errs.Error {
	return nil
}

func (pgSeries) AwaitBarSeries(context.Context, *storage.Queries, *orm.SeriesInfo, orm.SeriesBinding, *orm.DataRecord) *errs.Error {
	return nil
}

func (pgSeries) AwaitSeriesCoverage(context.Context, *dbSeriesRepo, *orm.SeriesInfo, int32, int64, int64) *errs.Error {
	return nil
}

func (pgSeries) DeleteSeriesRange(ctx context.Context, _ *dbSeriesRepo, q *storage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32, startMS, endMS int64) *errs.Error {
	return deleteSeriesRangePg(ctx, q, info, binding, sid, startMS, endMS)
}

func (pgSeries) SeriesRange(ctx context.Context, _ *dbSeriesRepo, q *storage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32) (int64, int64, *errs.Error) {
	return seriesRangePg(ctx, q, info, binding, sid)
}
