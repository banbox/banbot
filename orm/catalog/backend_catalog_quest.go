package catalog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// questCatalog is the instrument-master side of the quest backend.
type questCatalog struct{ *storage.QuestBackend }

func (b questCatalog) InstrumentSelect() string {
	return strings.Replace(orm.InstrumentColumns, "sid, ts,", "sid, cast(ts as long) ts,", 1)
}

func (questCatalog) SeriesCountSQL() string {
	return `SELECT count(*) FROM (SELECT is_deleted FROM sranges_q LATEST BY sid, tbl, timeframe, start_ms
WHERE sid = $1) WHERE coalesce(is_deleted, false) = false`
}

func (b questCatalog) ListScopesSQL() string {
	return `SELECT DISTINCT scope
FROM (SELECT * FROM instrument_q
  LATEST BY sid)
WHERE coalesce(is_deleted, false) = false
ORDER BY scope`
}

func (b questCatalog) ListInstrumentsSQL(f InstrumentFilter) (string, []any) {
	var args []any
	// a sid list is part of the LATEST BY scan: sid is the key, so filtering before or after picks the same rows
	inner := `SELECT * FROM instrument_q
  LATEST BY sid`
	if sids := f.sidList(); sids != "" {
		inner += ` WHERE sid IN (` + sids + `)`
	}
	sqlText := `SELECT ` + b.InstrumentSelect() + `
FROM (` + inner + `)
WHERE coalesce(is_deleted, false) = false`
	if conds := f.conds(&args, false); conds != "" {
		sqlText += ` AND ` + conds
	}
	return sqlText + `
ORDER BY sid`, args
}

func (b questCatalog) ScopeAssetCountsSQL() string {
	return `SELECT scope, coalesce(asset, ''), count(*)
FROM (SELECT * FROM instrument_q
  LATEST BY sid)
WHERE coalesce(is_deleted, false) = false
GROUP BY scope, asset
ORDER BY scope, asset`
}

func (b questCatalog) InstrumentVersionTable() string { return storage.InstrumentTableQ }

func (b questCatalog) CurrentInstrument(ctx context.Context, q *storage.Queries, sid int32) (*orm.Instrument, error) {
	return waitForQuestInstrumentVisible(ctx, q, sid)
}

func (b questCatalog) WriteInstrumentVersion(ctx context.Context, q *storage.Queries, state *Catalog, cur, next *orm.Instrument, publish func() error) (bool, error) {
	ts, err := q.ReserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.SidAllocator()), storage.InstrumentTableQ, 1, cur.VerTime())
	if err != nil {
		return false, err
	}
	next.Ver = ts.UnixMicro()
	if err := insertInstrumentQuest(ctx, q.DB, next, ts, false); err != nil {
		return false, err
	}
	if err := publish(); err != nil {
		return true, err
	}
	return true, waitForQuestInstrumentTimestampVisible(ctx, q, next.ID, ts)
}

func (b questCatalog) WriteInstrumentVersions(ctx context.Context, q *storage.Queries, state *Catalog, todo []*orm.Instrument, floor int64, publish func(*orm.Instrument) error) (int, error) {
	start, err := q.ReserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.SidAllocator()),
		storage.InstrumentTableQ, len(todo), time.UnixMicro(floor).UTC())
	if err != nil {
		return 0, err
	}
	stamps := make([]time.Time, len(todo))
	for i, next := range todo {
		stamps[i] = start.Add(time.Duration(i) * time.Microsecond)
		next.Ver = stamps[i].UnixMicro()
		if err := insertInstrumentQuest(ctx, q.DB, next, stamps[i], false); err != nil {
			return i, err
		}
		if err := publish(next); err != nil {
			return i + 1, err
		}
	}
	for i, next := range todo {
		if err := waitForQuestInstrumentTimestampVisible(ctx, q, next.ID, stamps[i]); err != nil {
			return len(todo), err
		}
	}
	return len(todo), nil
}

func (b questCatalog) DeleteInstrument(ctx context.Context, q *storage.Queries, state *Catalog, sid int32) error {
	cur, err := waitForQuestInstrumentVisible(ctx, q, sid)
	if err != nil {
		return err
	}
	ts, err := q.ReserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.SidAllocator()), storage.InstrumentTableQ, 1, cur.VerTime())
	if err != nil {
		return err
	}
	if err := insertInstrumentQuest(ctx, q.DB, cur, ts, true); err != nil {
		return err
	}
	state.forget(sid)
	return waitForQuestInstrumentTimestampVisible(ctx, q, sid, ts)
}

func (b questCatalog) WriteAliases(ctx context.Context, q *storage.Queries, state *Catalog, aliases []*orm.SymbolAlias, del bool) error {
	ts, err := q.ReserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.SidAllocator()), storage.AliasTableQ, len(aliases), time.Time{})
	if err != nil {
		return err
	}
	last := ts
	for i, a := range aliases {
		last = ts.Add(time.Duration(i) * time.Microsecond)
		if _, err := q.DB.Exec(ctx, `INSERT INTO symbol_alias_q (ts, source, raw_id, start_ms, sid, end_ms, is_deleted)
VALUES ($1, $2, $3, $4, $5, $6, $7)`, last, a.Source, a.RawID, a.StartMs, a.Sid, a.EndMs, del); err != nil {
			return err
		}
		state.applyAlias(a, del)
	}
	return storage.WaitForQuestTimestampVisible(ctx, q, `SELECT max(ts) FROM symbol_alias_q`, nil, last, func() error {
		return orm.NotVisibleError("questdb row version not visible before timeout: table=symbol_alias_q rows=%d", len(aliases))
	})
}

func (b questCatalog) ReservationLease(ctx context.Context, q *storage.Queries, allocator *SIDAllocator) (func() error, error) {
	return acquireLocalSIDReservationLease(q.RecoverySync(), ctx, allocator, true)
}

func (b questCatalog) WriteRuleVersion(ctx context.Context, q *storage.Queries, ins *orm.Instrument) error {
	return insertInstrumentQuest(ctx, q.DB, ins, time.UnixMicro(ins.Ver).UTC(), false)
}

func (b questCatalog) AwaitRuleVersions(ctx context.Context, q *storage.Queries, written []*orm.Instrument) error {
	for _, ins := range written {
		sid, want := ins.ID, time.UnixMicro(ins.Ver).UTC()
		err := storage.WaitForQuestTimestampVisible(ctx, q, `SELECT max(ts) FROM instrument_q WHERE sid = $1 AND ts = $2`,
			[]any{sid, want}, want, func() error {
				return fmt.Errorf("questdb rule version not visible before timeout: table=instrument_q sid=%d ts=%s", sid, want.Format(time.RFC3339))
			})
		if err != nil {
			return err
		}
	}
	return nil
}

// AddInstruments registers new instruments in instrument_q. With a shared SID registry the registry owns the
// logical identity and the QuestDB write is a recoverable second phase; otherwise the SIDs are allocated here
// under the same-host reservation lease.
func (b questCatalog) AddInstruments(ctx context.Context, q *storage.Queries, state *Catalog, arg []*orm.Instrument) (result int64, retErr error) {
	allocator := state.SidAllocator()
	if registry := allocator.SIDRegistry(); registry != nil {
		return On(q).addSymbolsQuestDBWithRegistry(ctx, state, arg, registry)
	}
	recoveryRoot, err := exSymbolRecoveryRoot(state)
	if err != nil {
		return 0, err
	}
	releaseSIDLease, leaseErr := b.ReservationLease(ctx, q, allocator)
	if leaseErr != nil {
		return 0, leaseErr
	}
	defer func() {
		if releaseErr := releaseSIDLease(); releaseErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("release exchange symbol SID lease: %w", releaseErr))
		}
	}()
	unlock, lockErr := q.Store.LockVersionedTableProcess(ctx, storage.InstrumentTableQ, compactProcessLockRootForAllocator(allocator))
	if lockErr != nil {
		return 0, lockErr
	}
	defer func() {
		if releaseErr := unlock(); releaseErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("release instrument table lease: %w", releaseErr))
		}
	}()
	if err := reconcileInstrumentRecovery(ctx, q, state, allocator, recoveryRoot); err != nil {
		return 0, err
	}
	if err := state.reserveCanonicalSIDs(allocator); err != nil {
		return 0, err
	}
	newArg, pendingRows, err := reuseReservedAddSymbols(state, allocator, arg)
	if err != nil {
		return 0, err
	}
	if len(pendingRows) > 0 {
		if n, err := settlePendingInstrumentRows(ctx, q, state, allocator, recoveryRoot, int64(len(arg)), pendingRows); err != nil {
			return n, err
		}
	}
	newArg, err = reuseQuestDBCanonicalSymbols(ctx, q, state, newArg)
	if err != nil {
		return 0, err
	}
	if len(newArg) == 0 {
		return int64(len(arg)), nil
	}
	dbMax, err := queryMaxSidFromQDB(ctx, q.DB)
	if err != nil {
		return 0, err
	}
	prepareSymbolSIDAllocation(allocator, state, dbMax)
	now, err := q.ReserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(allocator), storage.InstrumentTableQ, len(newArg), time.Time{})
	if err != nil {
		return 0, err
	}
	pendingRows = allocateInstrumentRows(allocator, state, newArg, now)
	sharedMarkerPath, markerPath, err := ensurePendingExSymbolMarkers(ctx, q.RecoverySync(), allocator, recoveryRoot, pendingRows)
	if err != nil {
		return 0, err
	}
	w := instrumentWrite{rows: pendingRows, markerPath: markerPath, sharedMarkerPath: sharedMarkerPath}
	if n, err := insertInstrumentRows(ctx, q, w); err != nil {
		return n, err
	}
	return confirmInstrumentRows(ctx, q, state, allocator, w, "instrument", int64(len(newArg)), int64(len(arg)))
}

// reconcileInstrumentRecovery settles the shared SID reservations and every pending-marker root of the
// allocator against the instrument table. The caller holds the instrument table lease.
func reconcileInstrumentRecovery(ctx context.Context, q *storage.Queries, state *Catalog, allocator *SIDAllocator, recoveryRoot string) error {
	if err := reconcileSharedSIDReservations(ctx, q, state, allocator); err != nil {
		return err
	}
	for _, root := range recoveryRootsForAllocator(allocator, recoveryRoot) {
		if err := reconcilePendingExSymbolMarkersLocked(ctx, q, state, root); err != nil {
			return err
		}
	}
	return nil
}

// settlePendingInstrumentRows waits for rows an earlier attempt left pending to become visible, then reconciles
// the recovery state. A visibility timeout keeps the marker and fails; n is the count the caller reports.
func settlePendingInstrumentRows(ctx context.Context, q *storage.Queries, state *Catalog, allocator *SIDAllocator,
	recoveryRoot string, total int64, pendingRows []ExSymbolRecoveryRow) (int64, error) {
	sharedMarkerPath, markerPath, markerErr := ensurePendingExSymbolMarkers(
		ctx, q.RecoverySync(), allocator, recoveryRoot, pendingRows)
	if markerErr != nil {
		return 0, markerErr
	}
	visible, visibleErr := questInstrumentsVisible(ctx, q, pendingRows)
	if visibleErr != nil {
		return total, visibleErr
	}
	if !visible {
		ids := make([]int32, len(pendingRows))
		for i, row := range pendingRows {
			ids[i] = row.ID
		}
		log.Warn("questdb pending instrument rows still not visible after timeout; retain recovery marker",
			zap.Int32s("sids", ids), zap.String("marker", markerPath), zap.String("shared_marker", sharedMarkerPath))
		return total, orm.NotVisibleTimeoutError(
			"questdb instrument rows not visible before timeout: sids=%v", ids)
	}
	if err := reconcileInstrumentRecovery(ctx, q, state, allocator, recoveryRoot); err != nil {
		return total, err
	}
	for _, row := range pendingRows {
		key := orm.InstrumentKey(row.Scope, row.Symbol)
		if allocator.PendingSID(key) != 0 {
			return total, fmt.Errorf("visible instrument SID %d remained pending for logical symbol %s", row.ID, key)
		}
	}
	return total, nil
}

// allocateInstrumentRows gives each new instrument its SID (a pending SID of the same logical symbol wins) and
// its write timestamp: now plus the row index in microseconds, which is also the row's version.
func allocateInstrumentRows(allocator *SIDAllocator, state *Catalog, newArg []*orm.Instrument, now time.Time) []ExSymbolRecoveryRow {
	ids := make([]int32, len(newArg))
	for i := range newArg {
		key := orm.InstrumentKey(newArg[i].Scope, newArg[i].Symbol)
		if pendingID := allocator.PendingSID(key); pendingID > 0 {
			ids[i] = pendingID
		} else {
			ids[i] = nextSymbolSID(allocator, state)
		}
	}
	rows := pendingExSymbolRows(newArg, ids)
	for i := range rows {
		rows[i].WriteTS = now.Add(time.Duration(i) * time.Microsecond)
		rows[i].Ver = rows[i].WriteTS.UnixMicro()
	}
	return rows
}

// instrumentWrite is a batch of instrument rows with the recovery markers that cover it.
type instrumentWrite struct {
	rows             []ExSymbolRecoveryRow
	markerPath       string
	sharedMarkerPath string
}

// insertMarkBatch is how many written rows are recorded in the recovery markers at once. A marker rewrite is a
// synced file replacement of the whole batch, so recording every row costs quadratic time on a first sync.
const insertMarkBatch = 256

// insertInstrumentRows writes the rows one by one and records them as inserted in both markers, a batch at a
// time and before returning. A row written but not yet recorded when the process dies is replayed with the same
// version, which changes nothing. n is the number of rows written when it fails.
func insertInstrumentRows(ctx context.Context, q *storage.Queries, w instrumentWrite) (int64, error) {
	marked := 0
	mark := func(end int) error {
		for _, path := range []string{w.markerPath, w.sharedMarkerPath} {
			if err := markPendingExSymbolRowsInserted(q.RecoverySync(), path, w.rows[marked:end]); err != nil {
				return err
			}
		}
		marked = end
		return nil
	}
	for i := range w.rows {
		if err := insertInstrumentQuest(ctx, q.DB, &w.rows[i].Instrument, w.rows[i].WriteTS, false); err != nil {
			return int64(i), errors.Join(err, mark(i))
		}
		if i+1-marked >= insertMarkBatch || i+1 == len(w.rows) {
			if err := mark(i + 1); err != nil {
				return int64(i + 1), err
			}
		}
	}
	return 0, nil
}

// confirmInstrumentRows waits for the written rows to become visible and only then caches them and drops the
// recovery markers. A visibility timeout keeps the markers (kind names the write in the error) and fails. okN is
// the count reported once the rows were written; visErrN the one for a failed visibility read.
func confirmInstrumentRows(ctx context.Context, q *storage.Queries, state *Catalog, allocator *SIDAllocator,
	w instrumentWrite, kind string, visErrN, okN int64) (int64, error) {
	visible, err := questInstrumentsVisible(ctx, q, w.rows)
	if err != nil {
		return visErrN, err
	}
	if !visible {
		ids := make([]int32, 0, len(w.rows))
		for _, row := range w.rows {
			ids = append(ids, row.ID)
		}
		log.Warn("questdb "+kind+" rows still not visible after timeout; retain recovery marker",
			zap.Int32s("sids", ids), zap.String("marker", w.markerPath), zap.String("shared_marker", w.sharedMarkerPath))
		return okN, orm.NotVisibleTimeoutError(
			"questdb "+kind+" rows not visible before timeout: sids=%v", ids)
	}
	if err := cacheConfirmedQuestExSymbols(ctx, q, state, allocator, w.rows); err != nil {
		return okN, err
	}
	if err := removePendingExSymbolMarkerRows(q.RecoverySync(), w.markerPath, w.rows); err != nil {
		// Keep the marker when cleanup fails. A later recovery pass can safely
		// re-check the rows and remove it.
		return okN, err
	}
	if err := removeSharedSIDReservations(q.RecoverySync(), allocator, w.rows); err != nil {
		// The QuestDB row is confirmed, but retain the shared ledger when its
		// durable cleanup fails so another writer can reconcile it safely.
		return okN, err
	}
	return okN, nil
}
