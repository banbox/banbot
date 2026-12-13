package series

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"math"
	"math/rand"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/qdbx"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/stats"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5/pgxpool"
)

type SeriesRepo interface {
	EnsureSeriesTable(ctx context.Context, info *orm.SeriesInfo) *errs.Error
	InsertSeriesBatch(ctx context.Context, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error
	QuerySeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*orm.DataRecord, *errs.Error)
	DeleteSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error
	UpdateSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error
	UpdateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error
	GetSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32) (int64, int64, *errs.Error)
}

type SeriesRangeRepo interface {
	MissingSeriesRanges(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) ([]orm.MSRange, *errs.Error)
}

type atomicSeriesWriter interface {
	WriteSeriesBatch(ctx context.Context, info *orm.SeriesInfo, sid int32, rows []*orm.DataRecord) *errs.Error
}

const seriesQuestRewriteDeleteRatio = 0.5

// NewSeriesRepo creates a repository bound to an explicit Storage owner. A nil Storage is an invalid dependency:
// every operation of the repository fails with a configuration error.
func NewSeriesRepo(storage *ormStorage.Storage) SeriesRepo {
	return &dbSeriesRepo{storage: storage}
}

type dbSeriesRepo struct {
	storage *ormStorage.Storage
}

func (r *dbSeriesRepo) conn(ctx context.Context) (*ormStorage.Queries, *pgxpool.Conn, *errs.Error) {
	if r == nil || r.storage == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "series repository storage is required")
	}
	return r.storage.Conn(ctx)
}

func (r *dbSeriesRepo) readLock(ctx context.Context, table string) (func(), error) {
	if r == nil || r.storage == nil {
		return func() {}, nil
	}
	return r.storage.LockTableRead(ctx, table)
}

func (r *dbSeriesRepo) writeLock(table string) (func(), bool, error) {
	if r == nil || r.storage == nil {
		return func() {}, false, nil
	}
	return r.storage.TryLockTableWrite(table)
}

func (r *dbSeriesRepo) EnsureSeriesTable(ctx context.Context, info *orm.SeriesInfo) *errs.Error {
	if err := ValidateSeriesInfo(info); err != nil {
		return err
	}
	q, conn, err := r.conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	binding := orm.NormalizedSeriesBinding(info.Binding)
	unlock, lockErr := r.readLock(ctx, binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return r.ensureSeriesTableLocked(ctx, q, info)
}

func (r *dbSeriesRepo) ensureSeriesTableLocked(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo) *errs.Error {
	sqlText := On(q).SeriesBackend().SeriesTableDDL(info)
	if _, err_ := q.DB.Exec(ctx, sqlText); err_ != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
	}
	return nil
}

func (r *dbSeriesRepo) InsertSeriesBatch(ctx context.Context, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	if len(rows) == 0 {
		return nil
	}
	if err := ValidateSeriesInfo(info); err != nil {
		return err
	}
	q, conn, err := r.conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	binding := orm.NormalizedSeriesBinding(info.Binding)
	unlock, lockErr := r.readLock(ctx, binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	if err := r.ensureSeriesTableLocked(ctx, q, info); err != nil {
		return err
	}
	return r.insertSeriesBatchLocked(ctx, q, info, rows)
}

func (r *dbSeriesRepo) insertSeriesBatch(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	unlock, lockErr := q.Store.LockTableRead(ctx, binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return r.insertSeriesBatchLocked(ctx, q, info, rows)
}

func (r *dbSeriesRepo) insertSeriesBatchLocked(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, rows []*orm.DataRecord) *errs.Error {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	cols := []string{
		ormStorage.QuoteIdent(binding.SIDColumn),
		ormStorage.QuoteIdent(binding.TimeColumn),
		ormStorage.QuoteIdent(binding.EndColumn),
	}
	be := On(q).SeriesBackend()
	for _, field := range binding.Fields {
		cols = append(cols, ormStorage.QuoteIdent(field.Name))
	}
	upsertTail := be.SeriesUpsertTail(binding)

	const batchRows = 200
	for start := 0; start < len(rows); start += batchRows {
		stop := min(len(rows), start+batchRows)
		args := make([]any, 0, (stop-start)*(3+len(binding.Fields)))
		var sb strings.Builder
		fmt.Fprintf(&sb, "INSERT INTO %s (%s) VALUES ", ormStorage.QuoteIdent(binding.Table), strings.Join(cols, ", "))
		for rowIdx := start; rowIdx < stop; rowIdx++ {
			row := rows[rowIdx]
			if row == nil {
				return errs.NewMsg(core.ErrBadConfig, "series row is nil")
			}
			if row.Sid <= 0 {
				return errs.NewMsg(core.ErrBadConfig, "series row sid is required")
			}
			if row.EndMS <= row.TimeMS {
				return errs.NewMsg(core.ErrBadConfig, "series row end_ms must be greater than time_ms")
			}
			if rowIdx > start {
				sb.WriteByte(',')
			}
			sb.WriteByte('(')
			for colIdx := 0; colIdx < len(cols); colIdx++ {
				if colIdx > 0 {
					sb.WriteByte(',')
				}
				sb.WriteString(fmt.Sprintf("$%d", len(args)+colIdx+1))
			}
			sb.WriteByte(')')

			args = append(args, row.Sid)
			args = append(args, be.SeriesTimeArg(row.TimeMS), row.EndMS)
			for _, field := range binding.Fields {
				val := row.Values[field.Name]
				normVal, err_ := normalizeSeriesFieldValue(field.Type, val)
				if err_ != nil {
					return errs.NewMsg(core.ErrBadConfig, "series row field %q invalid: %v", field.Name, err_)
				}
				args = append(args, normVal)
			}
		}
		sb.WriteString(upsertTail)
		if _, err_ := q.DB.Exec(ctx, sb.String(), args...); err_ != nil {
			return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
		}
	}
	return be.AwaitSeriesRows(ctx, q, info, rows)
}

func buildSeriesConflictAssignments(binding orm.SeriesBinding) []string {
	binding = orm.NormalizedSeriesBinding(binding)
	keyColumns := map[string]struct{}{
		binding.SIDColumn:  {},
		binding.TimeColumn: {},
	}
	seen := make(map[string]struct{}, len(binding.Fields)+1)
	assigns := make([]string, 0, len(binding.Fields)+1)
	add := func(name string) {
		if name == "" {
			return
		}
		if _, ok := keyColumns[name]; ok {
			return
		}
		if _, ok := seen[name]; ok {
			return
		}
		seen[name] = struct{}{}
		quoted := ormStorage.QuoteIdent(name)
		assigns = append(assigns, fmt.Sprintf("%s = EXCLUDED.%s", quoted, quoted))
	}
	add(binding.EndColumn)
	for _, field := range binding.Fields {
		add(field.Name)
	}
	return assigns
}

func (r *dbSeriesRepo) WriteSeriesBatch(ctx context.Context, info *orm.SeriesInfo, sid int32, rows []*orm.DataRecord) *errs.Error {
	if len(rows) == 0 {
		return nil
	}
	if err := ValidateSeriesInfo(info); err != nil {
		return err
	}
	q, conn, err := r.conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	binding := orm.NormalizedSeriesBinding(info.Binding)
	unlock, lockErr := r.readLock(ctx, binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	if err := r.ensureSeriesTableLocked(ctx, q, info); err != nil {
		return err
	}
	unit, txErr := On(q).SeriesBackend().BeginInsert(ctx, q)
	if txErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, txErr)
	}
	defer unit.Rollback(ctx)
	write := unit.Write
	oldEnds, oldErr := seriesRowEnds(ctx, write, info, sid, rows)
	if oldErr != nil {
		return oldErr
	}
	if err := r.insertSeriesBatchLocked(ctx, write, info, rows); err != nil {
		return err
	}
	for _, row := range rows {
		if oldEnd := oldEnds[row.TimeMS]; oldEnd > row.EndMS {
			if err := On(write).UpdateSRanges(ctx, sid, binding.Table, info.TimeFrame, row.EndMS, oldEnd, false); err != nil {
				return ormStorage.NewDbErr(core.ErrDbExecFail, err)
			}
		}
	}
	if err := On(write).updateSeriesCoverage(ctx, info, sid, rows[0].TimeMS, rows[len(rows)-1].EndMS, rows); err != nil {
		return err
	}
	if err := unit.Commit(ctx); err != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func seriesRowEnds(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, sid int32, rows []*orm.DataRecord) (map[int64]int64, *errs.Error) {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	result := make(map[int64]int64)
	wanted := make(map[int64]bool, len(rows))
	for _, row := range rows {
		wanted[row.TimeMS] = true
	}
	be := On(q).SeriesBackend()
	startVal, endVal := be.SeriesTimeArg(rows[0].TimeMS), be.SeriesTimeArg(rows[len(rows)-1].TimeMS)
	timeProjection := be.TimeMSExpr(ormStorage.QuoteIdent(binding.TimeColumn))
	query := fmt.Sprintf("SELECT %s, %s FROM %s WHERE %s = $1 AND %s >= $2 AND %s <= $3",
		timeProjection, ormStorage.QuoteIdent(binding.EndColumn), ormStorage.QuoteIdent(binding.Table), ormStorage.QuoteIdent(binding.SIDColumn),
		ormStorage.QuoteIdent(binding.TimeColumn), ormStorage.QuoteIdent(binding.TimeColumn))
	dbRows, err := q.DB.Query(ctx, query, sid, startVal, endVal)
	if err != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	defer dbRows.Close()
	for dbRows.Next() {
		var timeMS, endMS int64
		if err := dbRows.Scan(&timeMS, &endMS); err != nil {
			return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err)
		}
		if wanted[timeMS] && endMS > result[timeMS] {
			result[timeMS] = endMS
		}
	}
	if err := dbRows.Err(); err != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	return result, nil
}

func (r *dbSeriesRepo) QuerySeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, limit int) ([]*orm.DataRecord, *errs.Error) {
	if err := ValidateSeriesInfo(info); err != nil {
		return nil, err
	}
	q, conn, err := r.conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()

	binding := orm.NormalizedSeriesBinding(info.Binding)
	unlock, lockErr := r.readLock(ctx, binding.Table)
	if lockErr != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	be := On(q).SeriesBackend()
	covered, hasCover, err_ := be.SeriesCoverage(ctx, q, sid, binding.Table, info.TimeFrame, startMS, endMS)
	if err_ != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
	}
	if !hasCover {
		return nil, nil
	}
	sqlText := seriesRangeSQL(be, binding, true, limit)
	rows, err_ := q.DB.Query(ctx, sqlText, seriesRangeArgs(be, sid, startMS, endMS, limit)...)
	if err_ != nil {
		if be.MissingTableIsEmpty(err_) {
			return nil, nil
		}
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
	}
	defer rows.Close()

	var out []*orm.DataRecord
	clientLimit := limit > 0 && !be.PushLimit()
	byteCounter := orm.SeriesByteCounter{Limit: orm.SeriesReadByteLimit(ctx)}
	for rows.Next() {
		rec, err_ := scanSeriesRecord(rows, binding.Fields)
		if err_ != nil {
			return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
		}
		if covered != nil && !seriesRangeCovered(rec.TimeMS, covered) {
			continue
		}
		if err := byteCounter.AddRecord(rec); err != nil {
			return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err)
		}
		out = append(out, rec)
		if clientLimit && len(out) >= limit {
			break
		}
	}
	if err_ := rows.Err(); err_ != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
	}
	return out, nil
}

func (r *dbSeriesRepo) DeleteSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	if startMS >= endMS {
		return nil
	}
	if err := ValidateSeriesInfo(info); err != nil {
		return err
	}
	q, conn, err := r.conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()

	binding := orm.NormalizedSeriesBinding(info.Binding)
	return On(q).SeriesBackend().DeleteSeriesRange(ctx, r, q, info, binding, sid, startMS, endMS)
}

// deleteSeriesRangePg removes the rows of [startMS, endMS) and their coverage in one transaction.
func deleteSeriesRangePg(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32, startMS, endMS int64) *errs.Error {
	tx, write, err_ := q.Begin(ctx)
	if err_ != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	sqlText := fmt.Sprintf("DELETE FROM %s WHERE %s = $1 AND %s >= $2 AND %s < $3",
		ormStorage.QuoteIdent(binding.Table),
		ormStorage.QuoteIdent(binding.SIDColumn),
		ormStorage.QuoteIdent(binding.TimeColumn),
		ormStorage.QuoteIdent(binding.TimeColumn),
	)
	if _, err_ := write.DB.Exec(ctx, sqlText, sid, startMS, endMS); err_ != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
	}
	if err_ := On(write).UpdateSRanges(ctx, sid, binding.Table, info.TimeFrame, startMS, endMS, false); err_ != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
	}
	if err_ := tx.Commit(ctx); err_ != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
	}
	return nil
}

// deleteSeriesRangeQuest marks the range uncovered, waits until the persisted coverage shows it and rewrites the
// table when enough rows were deleted.
func deleteSeriesRangeQuest(ctx context.Context, r *dbSeriesRepo, q *ormStorage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32, startMS, endMS int64) *errs.Error {
	unlock, acquired, lockErr := r.writeLock(binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	if !acquired {
		return errs.NewMsg(core.ErrRunTime, "series table %s is in use by another process", binding.Table)
	}
	defer unlock()

	if err_ := On(q).UpdateSRanges(ctx, sid, binding.Table, info.TimeFrame, startMS, endMS, false); err_ != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
	}
	if err_ := waitForQuestSeriesCoverageDeletedWithQueries(ctx, q, info, sid, startMS, endMS); err_ != nil {
		return err_
	}
	if err_ := maybeRewriteQuestSeriesTableLocked(ctx, q, info, sid, startMS, endMS); err_ != nil {
		return err_
	}
	return nil
}

func (r *dbSeriesRepo) MissingSeriesRanges(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) ([]orm.MSRange, *errs.Error) {
	if startMS >= endMS {
		return nil, nil
	}
	if err := ValidateSeriesInfo(info); err != nil {
		return nil, err
	}
	q, conn, err := r.conn(ctx)
	if err != nil {
		return nil, err
	}
	defer conn.Release()
	binding := orm.NormalizedSeriesBinding(info.Binding)
	unlock, lockErr := r.readLock(ctx, binding.Table)
	if lockErr != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	spans, err_ := On(q).ListSRanges(ctx, sid, binding.Table, info.TimeFrame, startMS, endMS)
	if err_ != nil {
		return nil, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
	}
	return orm.SubtractMSRanges(orm.MSRange{Start: startMS, Stop: endMS}, answeredSeriesRanges(spans)), nil
}

func answeredSeriesRanges(spans []*orm.SRange) []orm.MSRange {
	// Missing means unanswered, not data-free: known-empty spans are answers too.
	answered := make([]orm.MSRange, 0, len(spans))
	for _, span := range spans {
		if span != nil && span.StopMs > span.StartMs {
			answered = append(answered, orm.MSRange{Start: span.StartMs, Stop: span.StopMs})
		}
	}
	return answered
}

func seriesRangeCovered(timeMS int64, covered []orm.MSRange) bool {
	for _, r := range covered {
		if timeMS < r.Start {
			return false
		}
		if timeMS >= r.Start && timeMS < r.Stop {
			return true
		}
	}
	return false
}

func maybeRewriteQuestSeriesTableLocked(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	binding := orm.NormalizedSeriesBinding(info.Binding)

	totalRows, err := countQuestSeriesRows(ctx, q, binding, sid, 0, 0)
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if totalRows == 0 {
		return nil
	}
	deleteRows, err := countQuestSeriesRows(ctx, q, binding, sid, startMS, endMS)
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if float64(deleteRows)/float64(totalRows) < seriesQuestRewriteDeleteRatio {
		return nil
	}
	covered, err := On(q).GetCoveredRanges(ctx, sid, binding.Table, info.TimeFrame, 0, math.MaxInt64)
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	covered = orm.MergeMSRanges(covered)
	return rewriteQuestSeriesTableLocked(ctx, q, info, sid, covered)
}

func countQuestSeriesRows(ctx context.Context, q *ormStorage.Queries, binding orm.SeriesBinding, sid int32, startMS, endMS int64) (int64, error) {
	sqlText := fmt.Sprintf("SELECT count(*) FROM %s WHERE %s = $1",
		ormStorage.QuoteIdent(binding.Table),
		ormStorage.QuoteIdent(binding.SIDColumn),
	)
	args := []any{sid}
	if startMS < endMS {
		sqlText += fmt.Sprintf(" AND cast(%s as long) >= $2 AND cast(%s as long) < $3",
			ormStorage.QuoteIdent(binding.TimeColumn), ormStorage.QuoteIdent(binding.TimeColumn))
		args = append(args, startMS*1000, endMS*1000)
	}
	var count int64
	err := q.DB.QueryRow(ctx, sqlText, args...).Scan(&count)
	return count, err
}

func questRewriteSnapshotRowCount(counts map[int32]int64) int64 {
	var total int64
	for _, count := range counts {
		total += count
	}
	return total
}

func verifyQuestRewriteSourceStable(ctx context.Context, q *ormStorage.Queries, table string, sourceTxn int64) error {
	stableTxn, err := q.Store.WaitForCompactWalApplied(ctx, q.DB, table)
	if err != nil {
		return err
	}
	if stableTxn != sourceTxn {
		return fmt.Errorf("source table changed during rewrite: table=%s before_txn=%d after_txn=%d", table, sourceTxn, stableTxn)
	}
	return nil
}

func rewriteQuestSeriesTableLocked(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, sid int32, covered []orm.MSRange) *errs.Error {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	tmpTable := fmt.Sprintf("%s_rewrite_%d_%06d", binding.Table, time.Now().UnixNano(), rand.Intn(1000000))
	backupTable := fmt.Sprintf("%s_backup_%d_%06d", binding.Table, time.Now().UnixNano(), rand.Intn(1000000))
	predicate := questSeriesRewritePredicate(binding, sid, covered)
	sourceTxn, err := q.Store.WaitForCompactWalApplied(ctx, q.DB, binding.Table)
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	expected, err := qdbx.CaptureTableSnapshot(ctx, q.DB, binding.Table, binding.SIDColumn, predicate)
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if err := verifyQuestRewriteSourceStable(ctx, q, binding.Table, sourceTxn); err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	createSQL, buildErr := qdbx.BuildRewriteSQL(tmpTable, binding.Table, predicate,
		seriesQuestPartitionBy(info.TimeFrame), binding.TimeColumn, expected.Columns)
	if buildErr != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, buildErr)
	}
	if _, err := q.DB.Exec(ctx, createSQL); err != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, qdbx.CleanupFailure(ctx, q.DB, tmpTable, fmt.Errorf("create series rewrite table: %w", err)))
	}
	if _, err := q.Store.WaitCompactVisibleCount(ctx, q.DB, tmpTable, questRewriteSnapshotRowCount(expected.Counts)); err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, qdbx.CleanupFailure(ctx, q.DB, tmpTable, err))
	}
	if err := q.VerifyQuestRewriteTableSnapshot(ctx, tmpTable, binding.SIDColumn, "", expected); err != nil {
		cause := fmt.Errorf("verify series rewrite table: %s", err.Short())
		return ormStorage.NewDbErr(core.ErrDbReadFail, qdbx.CleanupFailure(ctx, q.DB, tmpTable, cause))
	}
	return q.ReplaceVerifiedQuestTable(ctx, binding.Table, tmpTable, backupTable, binding.SIDColumn, predicate, expected)
}

func questSeriesRewritePredicate(binding orm.SeriesBinding, sid int32, covered []orm.MSRange) string {
	sidCol := ormStorage.QuoteIdent(binding.SIDColumn)
	timeCol := ormStorage.QuoteIdent(binding.TimeColumn)
	var keepTarget []string
	for _, r := range covered {
		if r.Stop <= r.Start {
			continue
		}
		keepTarget = append(keepTarget, fmt.Sprintf("(%s = %d AND cast(%s as long) >= %d AND cast(%s as long) < %d)",
			sidCol, sid, timeCol, r.Start*1000, timeCol, r.Stop*1000))
	}
	if len(keepTarget) == 0 {
		return fmt.Sprintf("%s <> %d", sidCol, sid)
	}
	return fmt.Sprintf("(%s <> %d OR %s)", sidCol, sid, strings.Join(keepTarget, " OR "))
}

func (r *dbSeriesRepo) UpdateSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	if err := ValidateSeriesInfo(info); err != nil {
		return err
	}
	q, conn, err := r.conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	binding := orm.NormalizedSeriesBinding(info.Binding)
	unlock, lockErr := r.readLock(ctx, binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	if err_ := On(q).UpdateSRanges(ctx, sid, binding.Table, info.TimeFrame, startMS, endMS, true); err_ != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err_)
	}
	return nil
}

func (r *dbSeriesRepo) UpdateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error {
	if err := ValidateSeriesInfo(info); err != nil {
		return err
	}
	q, conn, err := r.conn(ctx)
	if err != nil {
		return err
	}
	defer conn.Release()
	binding := orm.NormalizedSeriesBinding(info.Binding)
	unlock, lockErr := r.readLock(ctx, binding.Table)
	if lockErr != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, lockErr)
	}
	defer unlock()
	return On(q).updateSeriesCoverage(ctx, info, sid, startMS, endMS, rows)
}

func (q Store) updateSeriesCoverage(ctx context.Context, info *orm.SeriesInfo, sid int32, startMS, endMS int64, rows []*orm.DataRecord) *errs.Error {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	holes, err := orm.SeriesCoverageHoles(sid, startMS, endMS, rows)
	if err != nil {
		return err
	}
	if err := q.UpdateSRangesWithHoles(ctx, sid, binding.Table, info.TimeFrame, startMS, endMS, holes); err != nil {
		return ormStorage.NewDbErr(core.ErrDbExecFail, err)
	}
	return nil
}

func (r *dbSeriesRepo) GetSeriesRange(ctx context.Context, info *orm.SeriesInfo, sid int32) (int64, int64, *errs.Error) {
	if err := ValidateSeriesInfo(info); err != nil {
		return 0, 0, err
	}
	q, conn, err := r.conn(ctx)
	if err != nil {
		return 0, 0, err
	}
	defer conn.Release()
	binding := orm.NormalizedSeriesBinding(info.Binding)
	return On(q).SeriesBackend().SeriesRange(ctx, r, q, info, binding, sid)
}

// seriesRangePg is the covered span of a series on TimescaleDB, read from the relational sranges.
func seriesRangePg(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32) (int64, int64, *errs.Error) {
	row := q.DB.QueryRow(ctx, `SELECT min(start_ms), max(stop_ms)
FROM sranges
WHERE sid = $1 AND tbl = $2 AND timeframe = $3 AND has_data = true`, sid, binding.Table, info.TimeFrame)
	var start, stop *int64
	if err := row.Scan(&start, &stop); err != nil {
		return 0, 0, ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if start == nil || stop == nil {
		return 0, 0, nil
	}
	return *start, *stop, nil
}

// seriesRangeQuest is the covered span of a series on QuestDB, merged from the persisted coverage segments.
func seriesRangeQuest(ctx context.Context, r *dbSeriesRepo, q *ormStorage.Queries, info *orm.SeriesInfo, binding orm.SeriesBinding, sid int32) (int64, int64, *errs.Error) {
	unlock, lockErr := r.readLock(ctx, binding.Table)
	if lockErr != nil {
		return 0, 0, ormStorage.NewDbErr(core.ErrDbReadFail, lockErr)
	}
	defer unlock()
	covered, err_ := On(q).GetCoveredRanges(ctx, sid, binding.Table, info.TimeFrame, 0, math.MaxInt64)
	if err_ != nil {
		return 0, 0, ormStorage.NewDbErr(core.ErrDbReadFail, err_)
	}
	if len(covered) == 0 {
		return 0, 0, nil
	}
	return covered[0].Start, covered[len(covered)-1].Stop, nil
}

func seriesQuestPartitionBy(tf string) string {
	switch tf {
	case "1m":
		return "WEEK"
	case "1h", "1d":
		return "YEAR"
	default:
		return "MONTH"
	}
}

type questSeriesVisibleRow struct {
	sid    int32
	endMS  int64
	values map[string]any
}

// questSeriesVisibility is the plan of waiting until pending series rows can be read back: the rows expected
// per time and the statement that reads them. It is a pure function of the binding and the pending rows.
type questSeriesVisibility struct {
	expected map[int64]questSeriesVisibleRow
	sqlText  string
	args     []any
}

// planQuestSeriesVisibility validates and normalizes pendingRows into the rows the table must show, and builds
// the read of them: one row by key, or the time window [first, last] of several rows.
func planQuestSeriesVisibility(binding orm.SeriesBinding, sid int32, pendingRows []*orm.DataRecord) (*questSeriesVisibility, *errs.Error) {
	expected := make(map[int64]questSeriesVisibleRow, len(pendingRows))
	minTimeMS, maxTimeMS := int64(0), int64(0)
	for _, pending := range pendingRows {
		values := make(map[string]any, len(binding.Fields))
		for _, field := range binding.Fields {
			normVal, valueErr := normalizeSeriesFieldValue(field.Type, pending.Values[field.Name])
			if valueErr != nil {
				return nil, errs.NewMsg(core.ErrBadConfig, "series row field %q invalid: %v", field.Name, valueErr)
			}
			values[field.Name] = normVal
		}
		expected[pending.TimeMS] = questSeriesVisibleRow{
			sid:    pending.Sid,
			endMS:  pending.EndMS,
			values: values,
		}
		if len(expected) == 1 || pending.TimeMS < minTimeMS {
			minTimeMS = pending.TimeMS
		}
		if len(expected) == 1 || pending.TimeMS > maxTimeMS {
			maxTimeMS = pending.TimeMS
		}
	}
	selectCols := []string{
		ormStorage.QuoteIdent(binding.SIDColumn),
		fmt.Sprintf("cast(%s as long)/1000", ormStorage.QuoteIdent(binding.TimeColumn)),
		ormStorage.QuoteIdent(binding.EndColumn),
	}
	for _, field := range binding.Fields {
		selectCols = append(selectCols, ormStorage.QuoteIdent(field.Name))
	}
	plan := &questSeriesVisibility{expected: expected}
	if len(expected) == 1 {
		plan.sqlText = fmt.Sprintf("SELECT %s FROM %s WHERE %s = $1 AND %s = $2",
			strings.Join(selectCols, ", "),
			ormStorage.QuoteIdent(binding.Table),
			ormStorage.QuoteIdent(binding.SIDColumn),
			ormStorage.QuoteIdent(binding.TimeColumn),
		)
		plan.args = []any{sid, time.UnixMilli(minTimeMS).UTC()}
	} else {
		plan.sqlText = fmt.Sprintf("SELECT %s FROM %s WHERE %s = $1 AND %s >= $2 AND %s <= $3",
			strings.Join(selectCols, ", "),
			ormStorage.QuoteIdent(binding.Table),
			ormStorage.QuoteIdent(binding.SIDColumn),
			ormStorage.QuoteIdent(binding.TimeColumn),
			ormStorage.QuoteIdent(binding.TimeColumn),
		)
		plan.args = []any{sid, time.UnixMilli(minTimeMS).UTC(), time.UnixMilli(maxTimeMS).UTC()}
	}
	return plan, nil
}

// probe reads the planned rows once and reports whether all of them are visible with the expected content. A
// missing or stale row is "not yet" (false, nil), never an error: the caller polls.
func (p *questSeriesVisibility) probe(ctx context.Context, q *ormStorage.Queries, fields []orm.SeriesField) (bool, error) {
	if len(p.expected) == 1 {
		for timeMS, want := range p.expected {
			rec, scanErr := scanSeriesRecord(q.DB.QueryRow(ctx, p.sqlText, p.args...), fields)
			if ormStorage.IsNotFound(scanErr) {
				return false, nil
			}
			if scanErr != nil {
				return false, scanErr
			}
			return rec.Sid == want.sid && rec.TimeMS == timeMS && rec.EndMS == want.endMS &&
				reflect.DeepEqual(rec.Values, want.values), nil
		}
	}
	dbRows, queryErr := q.DB.Query(ctx, p.sqlText, p.args...)
	if ormStorage.IsNotFound(queryErr) {
		return false, nil
	}
	if queryErr != nil {
		return false, queryErr
	}
	defer dbRows.Close()
	seen := make(map[int64]struct{}, len(p.expected))
	for dbRows.Next() {
		rec, scanErr := scanSeriesRecord(dbRows, fields)
		if ormStorage.IsNotFound(scanErr) {
			return false, nil
		}
		if scanErr != nil {
			return false, scanErr
		}
		want, ok := p.expected[rec.TimeMS]
		if !ok || rec.Sid != want.sid {
			continue
		}
		if rec.EndMS != want.endMS || !reflect.DeepEqual(rec.Values, want.values) {
			return false, nil
		}
		seen[rec.TimeMS] = struct{}{}
	}
	if err := dbRows.Err(); err != nil {
		return false, err
	}
	return len(seen) == len(p.expected), nil
}

// waitQuestSeriesWalApplied waits until the WAL of the series table is applied (writerTxn caught up with the
// sequencer). A table QuestDB does not list yet counts as not applied.
func waitQuestSeriesWalApplied(ctx context.Context, q *ormStorage.Queries, binding orm.SeriesBinding) *errs.Error {
	applied, err := q.WaitSeries(ctx, func() (bool, error) {
		var sequencerTxn, writerTxn int64
		err := q.DB.QueryRow(ctx, `SELECT sequencerTxn, writerTxn FROM wal_tables() WHERE name = $1`,
			binding.Table).Scan(&sequencerTxn, &writerTxn)
		if ormStorage.IsNotFound(err) {
			return false, nil
		}
		return writerTxn >= sequencerTxn, err
	})
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if !applied {
		return orm.NotVisibleErr("questdb series WAL not applied in time: table=%s", binding.Table)
	}
	return nil
}

// waitForQuestSeriesVisible waits until the table WAL is applied and the pending rows (or, without any, the row
// at wantTimeMS) read back as written. It reports a timeout as an error and never clears anything: a caller
// keeps its recovery state when this fails.
func waitForQuestSeriesVisible(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, sid int32, wantTimeMS int64, pendingRows ...*orm.DataRecord) *errs.Error {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	if err := waitQuestSeriesWalApplied(ctx, q, binding); err != nil {
		return err
	}
	if len(pendingRows) == 0 {
		return waitForQuestSeriesKeyVisible(ctx, q, binding, sid, wantTimeMS)
	}
	plan, planErr := planQuestSeriesVisibility(binding, sid, pendingRows)
	if planErr != nil {
		return planErr
	}
	ok, err := q.WaitSeries(ctx, func() (bool, error) { return plan.probe(ctx, q, binding.Fields) })
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if ok {
		return nil
	}
	return orm.NotVisibleErr("questdb series rows not visible in time: table=%s sid=%d time_ms=%d",
		binding.Table, sid, wantTimeMS)
}

func waitForQuestSeriesKeyVisible(ctx context.Context, q *ormStorage.Queries, binding orm.SeriesBinding, sid int32, wantTimeMS int64) *errs.Error {
	sqlText := fmt.Sprintf("SELECT cast(%s as long)/1000 FROM %s WHERE %s = $1 AND %s = $2",
		ormStorage.QuoteIdent(binding.TimeColumn),
		ormStorage.QuoteIdent(binding.Table),
		ormStorage.QuoteIdent(binding.SIDColumn),
		ormStorage.QuoteIdent(binding.TimeColumn),
	)
	ok, err := q.WaitSeries(ctx, func() (bool, error) {
		var visibleTime *int64
		if err := q.DB.QueryRow(ctx, sqlText, sid, time.UnixMilli(wantTimeMS).UTC()).Scan(&visibleTime); err != nil {
			if ormStorage.IsNotFound(err) {
				return false, nil
			}
			return false, err
		}
		return visibleTime != nil && *visibleTime == wantTimeMS, nil
	})
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if ok {
		return nil
	}
	return orm.NotVisibleErr("questdb series rows not visible in time: table=%s sid=%d time_ms=%d",
		binding.Table, sid, wantTimeMS)
}

func waitForQuestSeriesCoverageDeletedWithQueries(ctx context.Context, q *ormStorage.Queries, info *orm.SeriesInfo, sid int32, startMS, endMS int64) *errs.Error {
	binding := orm.NormalizedSeriesBinding(info.Binding)
	ok, err := q.WaitSeries(ctx, func() (bool, error) {
		deleted, queryErr := questSeriesDeleteMarkerVisible(ctx, q, binding.Table, info.TimeFrame, sid, startMS, endMS)
		if queryErr != nil {
			if ormStorage.IsNotFound(queryErr) {
				return false, nil
			}
			return false, queryErr
		}
		if !deleted {
			return false, nil
		}
		covered, queryErr := questSeriesCoveredRangesFromDB(ctx, q, binding.Table, info.TimeFrame, sid, startMS, endMS)
		if queryErr != nil {
			if ormStorage.IsNotFound(queryErr) {
				return false, nil
			}
			return false, queryErr
		}
		return len(covered) == 0, nil
	})
	if err != nil {
		return ormStorage.NewDbErr(core.ErrDbReadFail, err)
	}
	if ok {
		return nil
	}
	return orm.NotVisibleErr("questdb series delete coverage not visible in time: table=%s sid=%d range=[%d,%d)",
		binding.Table, sid, startMS, endMS)
}

func questSeriesCoveredRangesFromDB(ctx context.Context, q *ormStorage.Queries, table, timeframe string, sid int32, startMS, endMS int64) ([]orm.MSRange, error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		return nil, lockErr
	}
	defer unlock()
	spans, err := On(q).loadSRangesSpansFromDB(ctx, sid, table, timeframe, startMS, endMS)
	if err != nil {
		return nil, err
	}
	out := make([]orm.MSRange, 0, len(spans))
	for _, s := range spans {
		if s.HasData && s.StopMs > s.StartMs {
			out = append(out, orm.MSRange{Start: s.StartMs, Stop: s.StopMs})
		}
	}
	return orm.MergeMSRanges(out), nil
}

func questSeriesDeleteMarkerVisible(ctx context.Context, q *ormStorage.Queries, table, timeframe string, sid int32, startMS, endMS int64) (bool, error) {
	unlock, lockErr := q.Store.LockCompactTableRead(ctx, "sranges_q")
	if lockErr != nil {
		return false, lockErr
	}
	defer unlock()
	rows, err := q.DB.Query(ctx, `SELECT start_ms, stop_ms, has_data
FROM (
  SELECT start_ms, stop_ms, has_data, is_deleted
  FROM (SELECT * FROM sranges_q
  LATEST BY sid, tbl, timeframe, start_ms WHERE sid = $1 AND tbl = $2 AND timeframe = $3 AND start_ms < $5)
  WHERE sid = $1 AND tbl = $2 AND timeframe = $3 AND stop_ms > $4 AND start_ms < $5
)
WHERE coalesce(is_deleted, false) = false`,
		sid, table, timeframe, startMS, endMS)
	if err != nil {
		return false, err
	}
	defer rows.Close()
	holes := make([]orm.MSRange, 0)
	for rows.Next() {
		var spanStart, spanStop int64
		var hasData bool
		if err := rows.Scan(&spanStart, &spanStop, &hasData); err != nil {
			return false, err
		}
		if !hasData && spanStop > spanStart {
			holes = append(holes, orm.MSRange{Start: spanStart, Stop: spanStop})
		}
	}
	if err := rows.Err(); err != nil {
		return false, err
	}
	missing := orm.SubtractMSRanges(orm.MSRange{Start: startMS, Stop: endMS}, holes)
	return len(missing) == 0, nil
}

// seriesRangeSQL renders the read of a series' rows with sid = $1 and a time in [$2, $3), ordered by time. The
// select list is the sid and time columns, the end column when withEnd, then the fields. An engine that pushes
// limits down appends LIMIT $4.
func seriesRangeSQL(d SeriesDialect, binding orm.SeriesBinding, withEnd bool, limit int) string {
	selectCols := []string{ormStorage.QuoteIdent(binding.SIDColumn), d.TimeMSExpr(ormStorage.QuoteIdent(binding.TimeColumn))}
	if withEnd {
		selectCols = append(selectCols, ormStorage.QuoteIdent(binding.EndColumn))
	}
	for _, field := range binding.Fields {
		selectCols = append(selectCols, d.FieldSelect(ormStorage.QuoteIdent(field.Name), field.Type))
	}
	sqlText := fmt.Sprintf("SELECT %s FROM %s WHERE %s = $1 AND %s ORDER BY %s",
		strings.Join(selectCols, ", "),
		ormStorage.QuoteIdent(binding.Table),
		ormStorage.QuoteIdent(binding.SIDColumn),
		d.TimeRangeCond(ormStorage.QuoteIdent(binding.TimeColumn)),
		ormStorage.QuoteIdent(binding.TimeColumn),
	)
	if limit > 0 && d.PushLimit() {
		sqlText += " LIMIT $4"
	}
	return sqlText
}

// seriesRangeArgs are the arguments of seriesRangeSQL.
func seriesRangeArgs(d SeriesDialect, sid int32, startMS, endMS int64, limit int) []any {
	args := []any{sid, d.TimeRangeArg(startMS), d.TimeRangeArg(endMS)}
	if limit > 0 && d.PushLimit() {
		args = append(args, limit)
	}
	return args
}

func scanSeriesRecord(rows orm.RowScanner, fields []orm.SeriesField) (*orm.DataRecord, error) {
	rec := &orm.DataRecord{Values: make(map[string]any, len(fields))}
	targets := make([]any, 0, 3+len(fields))
	targets = append(targets, &rec.Sid, &rec.TimeMS, &rec.EndMS)
	fieldTargets := make([]any, len(fields))
	for i, field := range fields {
		switch field.Type {
		case "float":
			var val sql.NullFloat64
			fieldTargets[i] = &val
		case "int":
			var val sql.NullInt64
			fieldTargets[i] = &val
		case "string", "json":
			var val sql.NullString
			fieldTargets[i] = &val
		case "bool":
			var val sql.NullBool
			fieldTargets[i] = &val
		default:
			return nil, fmt.Errorf("unsupported series field type %q", field.Type)
		}
		targets = append(targets, fieldTargets[i])
	}
	if err := rows.Scan(targets...); err != nil {
		return nil, err
	}
	rec.Closed = true
	for i, field := range fields {
		rec.Values[field.Name] = nil
		switch field.Type {
		case "float":
			if val := fieldTargets[i].(*sql.NullFloat64); val.Valid {
				rec.Values[field.Name] = val.Float64
			}
		case "int":
			if val := fieldTargets[i].(*sql.NullInt64); val.Valid {
				rec.Values[field.Name] = val.Int64
			}
		case "string", "json":
			if val := fieldTargets[i].(*sql.NullString); val.Valid {
				rec.Values[field.Name] = val.String
			}
		case "bool":
			if val := fieldTargets[i].(*sql.NullBool); val.Valid {
				rec.Values[field.Name] = val.Bool
			}
		}
	}
	return rec, nil
}

func ValidateSeriesInfo(info *orm.SeriesInfo) *errs.Error {
	if info == nil {
		return errs.NewMsg(core.ErrBadConfig, "series info is required")
	}
	if info.TimeFrame == "" {
		return errs.NewMsg(core.ErrBadConfig, "series timeframe is required")
	}
	binding := orm.NormalizedSeriesBinding(info.Binding)
	if binding.Table == "" || binding.TimeColumn == "" || binding.EndColumn == "" {
		return errs.NewMsg(core.ErrBadConfig, "series binding must define table/time/end columns")
	}
	seen := map[string]bool{
		binding.TimeColumn: true,
		binding.EndColumn:  true,
		binding.SIDColumn:  true,
	}
	for _, field := range binding.Fields {
		if field.Name == "" {
			return errs.NewMsg(core.ErrBadConfig, "series field name is required")
		}
		if seen[field.Name] {
			return errs.NewMsg(core.ErrBadConfig, "duplicate series column %q", field.Name)
		}
		seen[field.Name] = true
		switch field.Type {
		case "float", "int", "string", "bool", "json":
		default:
			return errs.NewMsg(core.ErrBadConfig, "unsupported series field type %q", field.Type)
		}
	}
	return nil
}

func normalizeSeriesFieldValue(fieldType string, value any) (any, error) {
	if value == nil {
		return nil, nil
	}
	switch fieldType {
	case "float":
		return stats.ToFloat64(value)
	case "int":
		return stats.ToInt64(value)
	case "string":
		return fmt.Sprint(value), nil
	case "bool":
		switch v := value.(type) {
		case bool:
			return v, nil
		case string:
			return strconv.ParseBool(v)
		default:
			return nil, fmt.Errorf("unsupported bool type %T", value)
		}
	case "json":
		switch v := value.(type) {
		case string:
			return v, nil
		case []byte:
			return string(v), nil
		default:
			data, err := json.Marshal(v)
			if err != nil {
				return nil, err
			}
			return string(data), nil
		}
	default:
		return nil, fmt.Errorf("unsupported field type %q", fieldType)
	}
}
