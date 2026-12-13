package series

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
)

// SeriesDialect is the spelling of the bar and series tables: time projection and bounds, column types, DDL and
// the SQL of the coverage tables. It is pure: no method touches the database.
type SeriesDialect interface {
	storage.Dialect

	// BarTimeColumn is the designated time column of the bar tables (time: ms bigint; ts: timestamp).
	BarTimeColumn() string
	// TimeMSExpr projects the time column col (already quoted) as epoch milliseconds.
	TimeMSExpr(col string) string
	// TimeRangeCond is the condition col >= $2 AND col < $3 on the arguments TimeRangeArg renders.
	TimeRangeCond(col string) string
	// TimeRangeArg is a bound of TimeRangeCond for a time in milliseconds.
	TimeRangeArg(ms int64) any
	// SeriesTimeArg is the argument that stores or compares a time in milliseconds against the time column of a
	// table with an own time column (bigint ms on TimescaleDB, timestamp on QuestDB).
	SeriesTimeArg(ms int64) any
	// BarTimeBound is the placeholder at pos and the argument of a bar time bound.
	BarTimeBound(pos int, ms int64) (string, any)
	// BarTimesSQL selects the start times of the bars of sid in [startMS, stopMS), at most limit; table is quoted.
	BarTimesSQL(table string, sid int32, startMS, stopMS int64, limit int) (string, []any)
	// SidTimeRangeSQL selects (sid, first time, last time) of every sid of table; where is an optional filter.
	SidTimeRangeSQL(table, where string) string
	// FieldSelect is the select expression of column col (quoted) holding a series field of fieldType.
	FieldSelect(col, fieldType string) string
	// PushLimit reports that a LIMIT in the statement bounds the rows read; otherwise the caller cuts the rows
	// itself, after filtering them by coverage.
	PushLimit() bool
	// SeriesUpsertTail is appended to a multi-row INSERT of a series table to make it an upsert (empty when the
	// table deduplicates itself).
	SeriesUpsertTail(binding orm.SeriesBinding) string
	// MissingTableIsEmpty reports that err only says the table does not exist yet, which reads as no rows.
	MissingTableIsEmpty(err error) bool
	// SeriesColumnType is the DDL type of a series field of fieldType.
	SeriesColumnType(fieldType string) string
	// SeriesTableDDL creates the table of a series with its own table.
	SeriesTableDDL(info *orm.SeriesInfo) string
	// AddColumnSQL adds a series field to table when it is missing.
	AddColumnSQL(table string, field orm.SeriesField) string
	// IgnoreAddColumnError reports an AddColumnSQL failure that only says the column exists already.
	IgnoreAddColumnError(err error) bool
	// ColumnNotVisible reports a read error that only says a just-added column is not readable yet.
	ColumnNotVisible(err error) bool
	// SchemaTypeName normalizes a physical column type for a schema description.
	SchemaTypeName(raw string) string
	// TransferColumnType is the type of an archive column of type typ written by the engine from on this one.
	TransferColumnType(typ string, from SeriesDialect) (string, error)
	// ArchiveQuestFlag is the engine tag an archive block records for its source.
	ArchiveQuestFlag() bool

	// SRangesBySidSQL lists every coverage segment of the sid in $1.
	SRangesBySidSQL() string
	// SRangeSidsSQL lists the sids with coverage of the given tables (every table when empty).
	SRangeSidsSQL(tables []string) (string, []any)
	// SRangeSummaryFrom is the FROM clause of the range summary, filtered by where.
	SRangeSummaryFrom(args ListSeriesRangeSummariesArgs, where string) string
	// PageSQL is the paging clause of a query that already binds nparams parameters, and the parameters it adds.
	PageSQL(nparams, offset, limit int) (string, []any)
	// ZeroSRangesSQL lists the (sid, tbl, timeframe) segments with a zero bound.
	ZeroSRangesSQL() string
	// GapTimeframesSQL lists the timeframes of (sid $1, table $2) that have data.
	GapTimeframesSQL() string
}

// ColumnInfo is one physical column of a table. Nullability is "nullable", "not-null" or empty when the engine
// has no per-column answer.
type ColumnInfo struct {
	Name        string
	Type        string
	Nullability string
}

// InsertUnit is the handle of one insert: on TimescaleDB a transaction of the caller's connection, on QuestDB
// the caller's own handle (every write is atomic by itself and asynchronous).
type InsertUnit struct {
	// Write is the handle every write of the unit goes through.
	Write *storage.Queries
	tx    pgx.Tx
}

// Commit makes the writes of the unit durable; a no-op without a transaction.
func (u *InsertUnit) Commit(ctx context.Context) error {
	if u.tx == nil {
		return nil
	}
	return u.tx.Commit(ctx)
}

// Rollback abandons the unit (a no-op after Commit). It completes even when ctx is cancelled.
func (u *InsertUnit) Rollback(ctx context.Context) {
	if u.tx == nil {
		return
	}
	rollbackOHLCVTransaction(ctx, u.tx)
}

// KlineOps are the K-line operations that differ between engines: reads of bars, unfinished bars, aggregation,
// pending-insert bookkeeping, writes and the visibility waits that follow them.
type KlineOps interface {
	KLineTimes(ctx context.Context, q *storage.Queries, sid int32, tf string, startMs, endMs int64) ([]int64, *errs.Error)
	KLineTimeRange(ctx context.Context, q *storage.Queries, sid int32, tf string) (int64, int64, *errs.Error)
	KlineNum(ctx context.Context, q *storage.Queries, sid int32, tf string, start, end int64) int
	QueryKlinesRange(ctx context.Context, q *storage.Queries, sid int32, tf string, startMS, endMS int64) ([]*banexg.Kline, error)
	QuerySeriesBatch(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, exsMap map[int32]*orm.Instrument, tf string, fields []string,
		startMs, finishEndMS, tfMSecs int64, handle func(int32, []*orm.DataSeries)) *errs.Error
	QuerySeriesRows(ctx context.Context, q *storage.Queries, exs *orm.Instrument, tf string, fields []string, startMs, finishEndMS int64,
		limit int, revRead, boundedReverse bool) ([]*orm.DataSeries, string, *errs.Error)

	QueryUnfinish(ctx context.Context, q *storage.Queries, sid int32, tf string, barStartMS int64) (*banexg.Kline, int64, *int64, error)
	SetUnfinish(ctx context.Context, q *storage.Queries, sid int32, tf string, endMS int64, bar *banexg.Kline, options storage.KlineRuntimeOptions) *errs.Error
	PurgeKlineUn(ctx context.Context, q *storage.Queries) *errs.Error
	DelKLineUn(ctx context.Context, q *storage.Queries, sid int32, tf string) *errs.Error

	// DelistMS is the delisting time of sid (TimescaleDB reads it from the catalog, QuestDB from exs).
	DelistMS(ctx context.Context, q *storage.Queries, sid int32, exs *orm.Instrument) (int64, *errs.Error)
	// AggregateBars rebuilds the bars of one aggregation window from the stored source bars.
	AggregateBars(ctx context.Context, q *storage.Queries, job *aggJob) *errs.Error
	DelBarTableSids(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, delSids map[int32]bool) *errs.Error
	// HoleDetectionCovered reports that the in-process coverage of unwritten rows already spans [startMS, endMS):
	// an empty read of the bars is then a stale snapshot, and recording a hole from it would overwrite
	// correct coverage.
	HoleDetectionCovered(q *storage.Queries, exs *orm.Instrument, tf string, startMS, endMS int64) bool

	// BeginInsert starts one insert unit (see InsertUnit).
	BeginInsert(ctx context.Context, q *storage.Queries) (*InsertUnit, error)
	InsertRows(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, rows []*orm.DataSeries) (int64, *errs.Error)
	InsertRowsLocked(ctx context.Context, q *storage.Queries, fam *orm.BarFamily, tf string, rows []*orm.DataSeries) (int64, *errs.Error)
	// WriteCounted reports whether a write that returned failed still counts its rows as written (QuestDB
	// batches are asynchronous: the rows already sent stay).
	WriteCounted(failed bool) bool
	// AwaitKlineTimestamp waits until the bar at timeMS is readable (PG: immediately).
	AwaitKlineTimestamp(ctx context.Context, q *storage.Queries, sid int32, tf string, timeMS int64) *errs.Error
	// AwaitKlineCoverage waits until the persisted coverage answers [startMS, endMS) (PG: immediately).
	AwaitKlineCoverage(ctx context.Context, q *storage.Queries, sid int32, tf string, startMS, endMS int64) *errs.Error
	// AwaitTableWal waits until every earlier write of table is applied (PG: immediately).
	AwaitTableWal(ctx context.Context, q *storage.Queries, table, what string) error

	// Pending-insert jobs (ins_kline) and their recovery.
	GetInsKline(ctx context.Context, q *storage.Queries, sid int32, tf string) (*orm.InsKline, error)
	GetAllInsKlines(ctx context.Context, q *storage.Queries) ([]*orm.InsKline, error)
	DelInsKline(ctx context.Context, q *storage.Queries, sid int32, tf string, ts time.Time) error
	// InsKlineVersion is the version stamp a new pending-insert row takes.
	InsKlineVersion(ctx context.Context, q *storage.Queries) (time.Time, error)
	AddInsKline(ctx context.Context, q *storage.Queries, arg AddInsKlineParams, ts time.Time) (time.Time, error)
	// RecoverPendingIns re-derives the range metadata of an interrupted insert; keep reports a job that must
	// stay for the next recovery pass.
	RecoverPendingIns(ctx context.Context, q *storage.Queries, job *orm.InsKline) (keep bool, err *errs.Error)
	// InsertGrace is the extra time a download waits for sranges to publish.
	InsertGrace(q *storage.Queries) time.Duration
	// CheckInsertOwnerExit fails when an insert owner exited and left its job behind (PG).
	CheckInsertOwnerExit(ctx context.Context, q *storage.Queries, sid int32, tf string) *errs.Error
	// DownloadSession is the handle a historical download runs on; sess is the caller's (nil: take one of the
	// storage). release is nil when nothing is to be released.
	DownloadSession(ctx context.Context, sess *storage.Queries) (*storage.Queries, func(), *errs.Error)

	// ConfirmBarEnrichGap and ConfirmBarEnrichGaps wait until the enrichment-gap records are readable.
	ConfirmBarEnrichGap(ctx context.Context, q *storage.Queries, sid int32, tf, kind string, startMS, stopMS int64, pending bool) *errs.Error
	ConfirmBarEnrichGaps(ctx context.Context, q *storage.Queries, b *barBatchEnricher)
	// AwaitBarColumns checks that the columns an UPDATE wrote are stored (QuestDB: waits for the WAL).
	AwaitBarColumns(ctx context.Context, q *storage.Queries, check func() (bool, error), table string, sid int32, fromMS, toMS int64) *errs.Error

	// TableColumns lists the physical columns of table.
	TableColumns(ctx context.Context, q *storage.Queries, table string) ([]ColumnInfo, error)
	// PhysicalManifestSupport fails when the engine cannot audit the physical K-line storage.
	PhysicalManifestSupport() *errs.Error
	// EnsureCompression sets up the compression policies of the engine (QuestDB: none).
	EnsureCompression(ctx context.Context) *errs.Error
}

// SRangeOps are the operations on the coverage ranges (sranges): QuestDB keeps them as an append-only versioned
// table, TimescaleDB as a relational one.
type SRangeOps interface {
	ListSRanges(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64) ([]*orm.SRange, error)
	CoveredRanges(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64) ([]orm.MSRange, error)
	UpdateSRanges(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64, hasData bool) error
	UpdateSRangesWithHoles(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMs, stopMs int64, holes []orm.MSRange) error
	DelKInfo(ctx context.Context, q *storage.Queries, sid int32, table, tf string) *errs.Error
	GetKlineRange(ctx context.Context, q *storage.Queries, sid int32, table, tf string) (int64, int64)
	BarTableRanges(ctx context.Context, q *storage.Queries, sids []int32, table, tf string) map[int32][2]int64

	// SRangeLock holds off the replacement of the coverage table while the caller reads it.
	SRangeLock(ctx context.Context, q *storage.Queries) (func(), error)
	// SRangeWritten reports that this process wrote coverage for (sid, table, tf) that a read may not show yet.
	SRangeWritten(q *storage.Queries, sid int32, table, tf string) bool
	// RepairMissingPartition repairs a table whose partition vanished and reports whether it did; err is the
	// failure that suggested it (PG: never).
	RepairMissingPartition(ctx context.Context, q *storage.Queries, err error, reason string) (bool, error)
}

// SeriesOps are the operations of the extension-series tables.
type SeriesOps interface {
	// SeriesCoverage reads the coverage that filters a range read: covered is nil when rows need no filter, and
	// found is false when nothing is covered (the read is empty without a query).
	SeriesCoverage(ctx context.Context, q *storage.Queries, sid int32, table, tf string, startMS, endMS int64) (covered []orm.MSRange, found bool, err error)
	// ExistingColumns lists the columns table has, when the engine must not add a column twice (nil: unknown).
	ExistingColumns(ctx context.Context, q *storage.Queries, table string) (map[string]bool, error)
	// AwaitSeriesRows waits until the rows just inserted are readable.
	AwaitSeriesRows(ctx context.Context, q *storage.Queries, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error
	// AwaitBarSeries waits until an extension write on a bar table is readable.
	AwaitBarSeries(ctx context.Context, q *storage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, last *orm.DataRecord) *errs.Error
	AwaitSeriesCoverage(ctx context.Context, r *dbSeriesRepo, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error
	DeleteSeriesRange(ctx context.Context, r *dbSeriesRepo, q *storage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32, startMS, endMS int64) *errs.Error
	SeriesRange(ctx context.Context, r *dbSeriesRepo, q *storage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32) (int64, int64, *errs.Error)
}

// archiveDialect is the dialect of the engine an archive block was written by.
func ArchiveDialect(quest bool) SeriesDialect {
	if quest {
		return questSeries{&storage.QuestBackend{}}
	}
	return pgSeries{&storage.PgBackend{}}
}

// SeriesBackend is the Backend with the K-line and series operations.
type SeriesBackend interface {
	storage.Backend
	SeriesDialect
	KlineOps
	SRangeOps
	SeriesOps
}

// seriesBackend is the series side of the storage's backend. It is resolved by type, not by branching on the
// engine: each backend file supplies its own.
func SeriesBackendOf(s *storage.Storage) SeriesBackend {
	switch b := s.Backend().(type) {
	case *storage.PgBackend:
		return pgSeries{b}
	case *storage.QuestBackend:
		return questSeries{b}
	}
	return nil
}

func (q Store) SeriesBackend() SeriesBackend { return SeriesBackendOf(q.Store) }

// transferColumnType maps an archive column type of the engine from onto the engine to: the physical type is kept
// within one engine, and goes through the generic field type across engines.
func transferColumnType(typ string, from, to SeriesDialect) (string, error) {
	t := strings.ToLower(strings.TrimSpace(typ))
	var generic string
	switch t {
	case "double precision", "double":
		generic = "float"
	case "real", "float":
		generic = "float"
	case "smallint", "short", "integer", "int", "bigint", "long", "byte":
		generic = "int"
	case "text", "varchar", "character varying", "string", "symbol":
		generic = "string"
	case "boolean", "bool":
		generic = "bool"
	case "json", "jsonb":
		generic = "json"
	default:
		return "", fmt.Errorf("unsupported archive column type %q", typ)
	}
	if from.Kind() == to.Kind() {
		return typ, nil
	}
	return to.SeriesColumnType(generic), nil
}

// seriesColumnDefs are the column definitions of a series table: sid, time, end and the fields.
func seriesColumnDefs(d SeriesDialect, binding orm.SeriesBinding, timeType string) []string {
	colDefs := []string{
		fmt.Sprintf("%s INT NOT NULL", storage.QuoteIdent(binding.SIDColumn)),
		fmt.Sprintf("%s %s NOT NULL", storage.QuoteIdent(binding.TimeColumn), timeType),
		fmt.Sprintf("%s %s NOT NULL", storage.QuoteIdent(binding.EndColumn), d.SeriesColumnType("int")),
	}
	for _, field := range binding.Fields {
		colDefs = append(colDefs, fmt.Sprintf("%s %s", storage.QuoteIdent(field.Name), d.SeriesColumnType(field.Type)))
	}
	return colDefs
}

// addColumnSQL is the statement shared by both engines that adds a series field.
func addColumnSQL(d SeriesDialect, table string, field orm.SeriesField) string {
	return fmt.Sprintf("ALTER TABLE %s ADD COLUMN IF NOT EXISTS %s %s",
		storage.QuoteIdent(table), storage.QuoteIdent(field.Name), d.SeriesColumnType(field.Type))
}
