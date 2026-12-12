package orm

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
)

// insKlineLocks is the in-process lock map of one Storage for active kline insert jobs.
// Key format: "<sid>/<timeframe>"  Value: ts assigned during AddInsKline.
// This avoids false "locked" detection caused by QuestDB WAL async commit lag:
// DelInsKline writes is_deleted=true to QuestDB but the WAL row may not be
// visible to LATEST BY queries immediately, making a subsequent GetInsKline
// see the old lock row and incorrectly block the next insert.
type insKlineLocks struct {
	mu sync.Mutex
	m  map[string]time.Time
}

// claim registers key unless it is held; seed supplies the timestamp of the claim while the lock is held, so
// two claimants never both reserve a version.
func (l *insKlineLocks) claim(key string, seed func() (time.Time, error)) (time.Time, bool, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if _, locked := l.m[key]; locked {
		return time.Time{}, false, nil
	}
	ts, err := seed()
	if err != nil {
		return time.Time{}, false, err
	}
	if l.m == nil {
		l.m = make(map[string]time.Time)
	}
	l.m[key] = ts
	return ts, true, nil
}

func (l *insKlineLocks) release(key string) {
	l.mu.Lock()
	delete(l.m, key)
	l.mu.Unlock()
}

func (l *insKlineLocks) get(key string) (time.Time, bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	ts, ok := l.m[key]
	return ts, ok
}

// insLocks is the insert-lock map of the storage; a Queries without a Storage has a private one.
func (q *Queries) insLocks() *insKlineLocks {
	if q.storage == nil {
		return &insKlineLocks{}
	}
	return &q.storage.insLocks
}

func insKlineLockKey(sid int32, timeframe string) string {
	return fmt.Sprintf("%d/%s", sid, timeframe)
}

func (q *Queries) insertLockKey(sid int32, timeframe string) string {
	key := insKlineLockKey(sid, timeframe)
	if q.storage != nil {
		key = q.storage.Identity() + "\x00" + key
	}
	return key
}

func (q *Queries) releaseInsertOwnership(sid int32, timeframe string, ts time.Time) error {
	err := q.releaseInsertFileLock(q.insertLockRoot(), sid, timeframe, ts)
	q.insLocks().release(q.insertLockKey(sid, timeframe))
	return err
}

type AddInsKlineParams struct {
	Sid       int32  `json:"sid"`
	Timeframe string `json:"timeframe"`
	StartMs   int64  `json:"start_ms"`
	StopMs    int64  `json:"stop_ms"`
}

func (q *Queries) GetInsKline(ctx context.Context, sid int32, timeframe string) (*InsKline, error) {
	return q.backend().GetInsKline(ctx, q, sid, timeframe)
}

func (q *Queries) getInsKlineQuest(ctx context.Context, sid int32, timeframe string) (*InsKline, error) {
	unlock := q.LockCompactTableRead("ins_kline_q")
	defer unlock()
	load := func() (*InsKline, error) {
		row := q.db.QueryRow(ctx, `SELECT sid, timeframe, ts, start_ms, stop_ms
FROM (SELECT * FROM ins_kline_q
  LATEST BY sid, timeframe WHERE sid = $1 AND timeframe = $2)
WHERE sid = $1 AND timeframe = $2 AND coalesce(is_deleted, false) = false`, sid, timeframe)
		var i InsKline
		if err := row.Scan(&i.Sid, &i.Timeframe, &i.Ts, &i.StartMs, &i.StopMs); err != nil {
			if err == pgx.ErrNoRows {
				return nil, nil
			}
			return nil, err
		}
		return &i, nil
	}
	item, err := load()
	if err != nil {
		repaired, repairErr := q.backend().RepairMissingPartition(ctx, q, err, "GetInsKline")
		if repairErr != nil {
			return nil, repairErr
		}
		if repaired {
			return load()
		}
	}
	return item, err
}

func (q *Queries) GetAllInsKlines(ctx context.Context) ([]*InsKline, error) {
	return q.backend().GetAllInsKlines(ctx, q)
}

func (q *Queries) getAllInsKlinesQuest(ctx context.Context) ([]*InsKline, error) {
	unlock := q.LockCompactTableRead("ins_kline_q")
	defer unlock()
	load := func() ([]*InsKline, error) {
		rows, err := q.db.Query(ctx, `SELECT sid, timeframe, ts, start_ms, stop_ms
FROM (SELECT * FROM ins_kline_q
  LATEST BY sid, timeframe)
WHERE coalesce(is_deleted, false) = false`)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		var out []*InsKline
		for rows.Next() {
			var i InsKline
			if err := rows.Scan(&i.Sid, &i.Timeframe, &i.Ts, &i.StartMs, &i.StopMs); err != nil {
				return nil, err
			}
			out = append(out, &i)
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
		return out, nil
	}
	items, err := load()
	if err != nil {
		repaired, repairErr := q.backend().RepairMissingPartition(ctx, q, err, "GetAllInsKlines")
		if repairErr != nil {
			return nil, repairErr
		}
		if repaired {
			return load()
		}
	}
	return items, err
}

func (q *Queries) DelInsKline(ctx context.Context, sid int32, timeframe string, ts time.Time) error {
	return q.backend().DelInsKline(ctx, q, sid, timeframe, ts)
}

func (q *Queries) delInsKlinePgOwned(ctx context.Context, sid int32, timeframe string, ts time.Time) error {
	err := q.delInsKlinePg(ctx, sid, timeframe)
	releaseErr := q.releaseInsertOwnership(sid, timeframe, ts)
	if err != nil {
		return err
	}
	return releaseErr
}

func (q *Queries) delInsKlineQuest(ctx context.Context, sid int32, timeframe string, ts time.Time) error {
	unlock := q.LockCompactTableRead("ins_kline_q")
	defer unlock()
	deleteTS, versionErr := q.reserveMetadataVersions(ctx, "ins_kline_q", 1, ts)
	if versionErr != nil {
		return versionErr
	}
	write := func() error {
		_, err := q.db.Exec(ctx, `INSERT INTO ins_kline_q (sid, timeframe, ts, start_ms, stop_ms, is_deleted)
	VALUES ($1, $2, $3, 0, 0, true)`, sid, timeframe, deleteTS)
		return err
	}
	err := write()
	if err != nil {
		repaired, repairErr := q.backend().RepairMissingPartition(ctx, q, err, "DelInsKline")
		if repairErr != nil {
			return repairErr
		}
		if repaired {
			err = write()
		}
	}
	// Keep the table access guard through ownership release so a compact cannot
	// replace the lease table in the middle of this logical operation.
	releaseErr := q.releaseInsertOwnership(sid, timeframe, ts)
	if err != nil {
		return err
	}
	q.MarkTableForCompact("ins_kline_q", 1)
	return releaseErr
}

func (q *Queries) AddInsKline(ctx context.Context, arg AddInsKlineParams) (time.Time, error) {
	key := q.insertLockKey(arg.Sid, arg.Timeframe)
	ts, held, err := q.insLocks().claim(key, func() (time.Time, error) {
		return q.backend().InsKlineVersion(ctx, q)
	})
	if err != nil || !held {
		return time.Time{}, err
	}
	claimed, err := q.acquireInsertFileLock(q.insertLockRoot(), arg.Sid, arg.Timeframe, ts)
	if err != nil || !claimed {
		q.insLocks().release(key)
		return time.Time{}, err
	}
	return q.backend().AddInsKline(ctx, q, arg, ts)
}

// addInsKlinePg records the pending insert of arg on TimescaleDB, where the row is the lease: a taken row
// releases the file lock again.
func (q *Queries) addInsKlinePg(ctx context.Context, arg AddInsKlineParams, ts time.Time) (time.Time, error) {
	claimed, err := q.tryAddInsKlinePg(ctx, arg)
	if err != nil || !claimed {
		_ = q.releaseInsertOwnership(arg.Sid, arg.Timeframe, ts)
		return time.Time{}, err
	}
	return ts, nil
}

// addInsKlineQuest appends the pending insert of arg as a new version of ins_kline_q.
func (q *Queries) addInsKlineQuest(ctx context.Context, arg AddInsKlineParams, ts time.Time) (time.Time, error) {
	unlock := q.LockCompactTableRead("ins_kline_q")
	defer unlock()

	write := func() error {
		_, err := q.db.Exec(ctx, `INSERT INTO ins_kline_q (sid, timeframe, ts, start_ms, stop_ms, is_deleted)
VALUES ($1, $2, $3, $4, $5, false)`, arg.Sid, arg.Timeframe, ts, arg.StartMs, arg.StopMs)
		return err
	}
	err := write()
	if err != nil {
		repaired, repairErr := q.backend().RepairMissingPartition(ctx, q, err, "AddInsKline")
		if repairErr != nil {
			err = repairErr
		} else if repaired {
			err = write()
		}
	}
	if err != nil {
		_ = q.releaseInsertOwnership(arg.Sid, arg.Timeframe, ts)
		return time.Time{}, err
	}
	return ts, nil
}

type SetListMSParams struct {
	ID       int32 `json:"id"`
	ListMs   int64 `json:"list_ms"`
	DelistMs int64 `json:"delist_ms"`
}

type SetAggRulesParams struct {
	ID       int32  `json:"id"`
	AggRules string `json:"agg_rules"`
}

func (q *Queries) AddInstruments(ctx context.Context, arg []*Instrument) (int64, error) {
	state, err := q.requireSymbolState()
	if err != nil {
		return 0, err
	}
	return q.addSymbols(ctx, state, arg)
}

func (q *CatalogQueries) AddInstruments(ctx context.Context, arg []*Instrument) (int64, error) {
	if q == nil {
		return 0, errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.symbolState()
	if state == nil {
		return 0, fmt.Errorf("explicit storage requires an explicit symbol state")
	}
	return q.Queries.addSymbols(ctx, state, arg)
}

func (q *Queries) addSymbols(ctx context.Context, state *Catalog, arg []*Instrument) (int64, error) {
	if state == nil {
		return 0, fmt.Errorf("symbol state is required")
	}
	allocator := state.sidAllocator()
	unlockEnsure := allocator.lockEnsure()
	defer unlockEnsure()
	return q.addSymbolsLocked(ctx, state, arg)
}

func (q *Queries) addSymbolsLocked(ctx context.Context, state *Catalog, arg []*Instrument) (result int64, retErr error) {
	allocator := state.sidAllocator()
	if q.isQuestDB() {
		if registry := allocator.SIDRegistry(); registry != nil {
			return q.addSymbolsQuestDBWithRegistry(ctx, state, arg, registry)
		}
	}
	if len(arg) == 0 && !q.isQuestDB() {
		return 0, nil
	}
	var err error
	var recoveryRoot string
	if q.isQuestDB() {
		recoveryRoot, err = exSymbolRecoveryRoot(state)
		if err != nil {
			return 0, err
		}
	}
	if q.isQuestDB() {
		releaseSIDLease, leaseErr := acquireLocalSIDReservationLease(q.recoverySync(), ctx, allocator, q.isQuestDB())
		if leaseErr != nil {
			return 0, leaseErr
		}
		defer func() {
			if releaseErr := releaseSIDLease(); releaseErr != nil {
				retErr = errors.Join(retErr, fmt.Errorf("release exchange symbol SID lease: %w", releaseErr))
			}
		}()
	}
	if !q.isQuestDB() {
		if err := state.reserveCanonicalSIDs(allocator); err != nil {
			return 0, err
		}
		newArg, pendingRows, err := reuseReservedAddSymbols(state, allocator, arg)
		if err != nil {
			return 0, err
		}
		if len(pendingRows) > 0 {
			return 0, fmt.Errorf("pending exchange symbol SID reservations require QuestDB visibility")
		}
		if len(newArg) == 0 {
			return int64(len(arg)), nil
		}
		result, err := q.addSymbolsPg(ctx, state, newArg)
		if err != nil {
			return result, err
		}
		return int64(len(arg)), nil
	}
	unlock, lockErr := q.storage.lockVersionedTableProcess(ctx, instrumentTableQ, compactProcessLockRootForAllocator(allocator))
	if lockErr != nil {
		return 0, lockErr
	}
	defer func() {
		if releaseErr := unlock(); releaseErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("release instrument table lease: %w", releaseErr))
		}
	}()
	if err := reconcileSharedSIDReservations(ctx, q, state, allocator); err != nil {
		return 0, err
	}
	for _, root := range recoveryRootsForAllocator(allocator, recoveryRoot) {
		if err := reconcilePendingExSymbolMarkersLocked(ctx, q, state, root); err != nil {
			return 0, err
		}
	}
	if err := state.reserveCanonicalSIDs(allocator); err != nil {
		return 0, err
	}
	newArg, pendingRows, err := reuseReservedAddSymbols(state, allocator, arg)
	if err != nil {
		return 0, err
	}
	if len(pendingRows) > 0 {
		sharedMarkerPath, markerPath, markerErr := ensurePendingExSymbolMarkers(
			q.recoverySync(), allocator, recoveryRoot, pendingRows)
		if markerErr != nil {
			return 0, markerErr
		}
		visible, visibleErr := questInstrumentsVisible(ctx, q, pendingRows)
		if visibleErr != nil {
			return int64(len(arg)), visibleErr
		}
		if !visible {
			ids := make([]int32, len(pendingRows))
			for i, row := range pendingRows {
				ids[i] = row.ID
			}
			log.Warn("questdb pending instrument rows still not visible after timeout; retain recovery marker",
				zap.Int32s("sids", ids), zap.String("marker", markerPath), zap.String("shared_marker", sharedMarkerPath))
			return int64(len(arg)), errs.NewMsg(core.ErrTimeout,
				"questdb instrument rows not visible before timeout: sids=%v", ids)
		}
		if err := reconcileSharedSIDReservations(ctx, q, state, allocator); err != nil {
			return int64(len(arg)), err
		}
		for _, root := range recoveryRootsForAllocator(allocator, recoveryRoot) {
			if err := reconcilePendingExSymbolMarkersLocked(ctx, q, state, root); err != nil {
				return int64(len(arg)), err
			}
		}
		for _, row := range pendingRows {
			key := instrumentKey(row.Scope, row.Symbol)
			if allocator.pendingSID(key) != 0 {
				return int64(len(arg)), fmt.Errorf("visible instrument SID %d remained pending for logical symbol %s", row.ID, key)
			}
		}
	}
	newArg, err = reuseQuestDBCanonicalSymbols(ctx, q, state, newArg)
	if err != nil {
		return 0, err
	}
	if len(newArg) == 0 {
		return int64(len(arg)), nil
	}
	dbMax, err := queryMaxSidFromQDB(ctx, q.db)
	if err != nil {
		return 0, err
	}
	prepareSymbolSIDAllocation(allocator, state, dbMax)
	now, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(allocator), instrumentTableQ, len(newArg), time.Time{})
	if err != nil {
		return 0, err
	}
	ids := make([]int32, len(newArg))
	for i := range newArg {
		key := instrumentKey(newArg[i].Scope, newArg[i].Symbol)
		if pendingID := allocator.pendingSID(key); pendingID > 0 {
			ids[i] = pendingID
		} else {
			ids[i] = nextSymbolSID(allocator, state)
		}
	}
	pendingRows = pendingExSymbolRows(newArg, ids)
	for i := range pendingRows {
		pendingRows[i].WriteTS = now.Add(time.Duration(i) * time.Microsecond)
	}
	sharedMarkerPath, markerPath, err := ensurePendingExSymbolMarkers(q.recoverySync(), allocator, recoveryRoot, pendingRows)
	if err != nil {
		return 0, err
	}
	for i := range newArg {
		pendingRows[i].Ver = pendingRows[i].WriteTS.UnixMicro()
		if err := insertInstrumentQuest(ctx, q.db, &pendingRows[i].Instrument, pendingRows[i].WriteTS, false); err != nil {
			return int64(i), err
		}
		if err := markPendingExSymbolRowInserted(q.recoverySync(), markerPath, pendingRows[i]); err != nil {
			return int64(i + 1), err
		}
		if err := markPendingExSymbolRowInserted(q.recoverySync(), sharedMarkerPath, pendingRows[i]); err != nil {
			return int64(i + 1), err
		}
	}
	visible, err := questInstrumentsVisible(ctx, q, pendingRows)
	if err != nil {
		return int64(len(newArg)), err
	}
	if !visible {
		log.Warn("questdb instrument rows still not visible after timeout; retain recovery marker",
			zap.Int32s("sids", ids), zap.String("marker", markerPath), zap.String("shared_marker", sharedMarkerPath))
		return int64(len(arg)), errs.NewMsg(core.ErrTimeout,
			"questdb instrument rows not visible before timeout: sids=%v", ids)
	}
	if err := cacheConfirmedQuestExSymbols(ctx, q, state, allocator, pendingRows); err != nil {
		return int64(len(arg)), err
	}
	if err := removePendingExSymbolMarkerRows(q.recoverySync(), markerPath, pendingRows); err != nil {
		// Keep the marker when cleanup fails. A later recovery pass can safely
		// re-check the rows and remove it.
		return int64(len(arg)), err
	}
	if err := removeSharedSIDReservations(q.recoverySync(), allocator, pendingRows); err != nil {
		// The QuestDB row is confirmed, but retain the shared ledger when its
		// durable cleanup fails so another writer can reconcile it safely.
		return int64(len(arg)), err
	}
	return int64(len(arg)), nil
}

// addSymbolsQuestDBWithRegistry keeps QuestDB as the physical catalog while a
// shared PostgreSQL registry owns logical identity. The registry operation is
// atomic; the QuestDB write remains a recoverable second phase because WAL has
// asynchronous visibility and no cross-database transaction exists.
func (q *Queries) addSymbolsQuestDBWithRegistry(ctx context.Context, state *Catalog,
	arg []*Instrument, registry *SymbolSIDRegistry) (result int64, retErr error) {
	recoveryRoot, err := exSymbolRecoveryRoot(state)
	if err != nil {
		return 0, err
	}
	allocator := state.sidAllocator()
	unlock, err := q.storage.lockVersionedTableProcess(ctx, instrumentTableQ, compactProcessLockRootForAllocator(allocator))
	if err != nil {
		return 0, err
	}
	defer func() {
		if releaseErr := unlock(); releaseErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("release instrument table lease: %w", releaseErr))
		}
	}()
	if err := reconcileSharedSIDReservations(ctx, q, state, allocator); err != nil {
		return 0, err
	}
	for _, root := range recoveryRootsForAllocator(allocator, recoveryRoot) {
		if err := reconcilePendingExSymbolMarkersLocked(ctx, q, state, root); err != nil {
			return 0, err
		}
	}
	if err := state.reserveCanonicalSIDs(allocator); err != nil {
		return 0, err
	}
	newArg, pendingRows, err := reuseReservedAddSymbols(state, allocator, arg)
	if err != nil {
		return 0, err
	}
	if len(pendingRows) > 0 {
		if result, retErr = waitForPendingQuestSymbols(ctx, q, state, allocator, recoveryRoot, arg, pendingRows); retErr != nil {
			return result, retErr
		}
	}

	// Import pre-existing physical rows before allocating any new SID. This
	// makes first deployment against an existing instrument_q catalog preserve
	// every already published physical identity.
	missing := make([]*Instrument, 0, len(newArg))
	for _, requested := range newArg {
		item, lookupErr := queryQuestDBCanonicalSymbol(ctx, q, requested)
		if lookupErr != nil {
			return 0, lookupErr
		}
		if item == nil {
			missing = append(missing, requested)
			continue
		}
		if err := state.validateReservedSymbol(item); err != nil {
			return 0, err
		}
		if _, err := registry.Adopt(ctx, item); err != nil {
			return 0, err
		}
		if err := state.cacheExSymbolChecked(item); err != nil {
			return 0, err
		}
	}
	if len(missing) == 0 {
		return int64(len(arg)), nil
	}
	physicalMax, err := queryMaxSidFromQDB(ctx, q.db)
	if err != nil {
		return 0, err
	}
	if err := registry.EnsureSIDFloor(ctx, physicalMax); err != nil {
		return 0, err
	}
	reservations, err := registry.Reserve(ctx, missing)
	if err != nil {
		return 0, err
	}
	if len(reservations) != len(missing) {
		return 0, fmt.Errorf("SID registry returned %d rows for %d symbols", len(reservations), len(missing))
	}
	var floor time.Time
	for _, reservation := range reservations {
		if reservation.WriteTS.After(floor) {
			floor = reservation.WriteTS
		}
	}
	now, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(allocator), instrumentTableQ, len(reservations), floor)
	if err != nil {
		return 0, err
	}
	rows := make([]exSymbolRecoveryRow, len(reservations))
	for i, reservation := range reservations {
		item := &reservation.Instrument
		if err := state.validateReservedSymbol(item); err != nil {
			return 0, err
		}
		writeTS := reservation.WriteTS
		if writeTS.IsZero() {
			// Test doubles may omit the timestamp. Production registries always
			// return the database-owned stable value.
			writeTS = now.Add(time.Duration(i) * time.Microsecond)
		}
		rows[i] = exSymbolRecoveryRow{Instrument: *item.Clone(), WriteTS: writeTS}
		rows[i].Ver = writeTS.UnixMicro()
	}
	sharedMarkerPath, markerPath, err := ensurePendingExSymbolMarkers(q.recoverySync(), allocator, recoveryRoot, rows)
	if err != nil {
		return 0, err
	}
	for i := range reservations {
		if err := insertInstrumentQuest(ctx, q.db, &rows[i].Instrument, rows[i].WriteTS, false); err != nil {
			return int64(i), err
		}
		if err := markPendingExSymbolRowInserted(q.recoverySync(), markerPath, rows[i]); err != nil {
			return int64(i + 1), err
		}
		if err := markPendingExSymbolRowInserted(q.recoverySync(), sharedMarkerPath, rows[i]); err != nil {
			return int64(i + 1), err
		}
	}
	visible, err := questInstrumentsVisible(ctx, q, rows)
	if err != nil {
		return int64(len(arg)), err
	}
	if !visible {
		ids := make([]int32, 0, len(rows))
		for _, row := range rows {
			ids = append(ids, row.ID)
		}
		log.Warn("questdb registry instrument rows still not visible after timeout; retain recovery marker",
			zap.Int32s("sids", ids), zap.String("marker", markerPath), zap.String("shared_marker", sharedMarkerPath))
		return int64(len(arg)), errs.NewMsg(core.ErrTimeout,
			"questdb registry instrument rows not visible before timeout: sids=%v", ids)
	}
	if err := cacheConfirmedQuestExSymbols(ctx, q, state, allocator, rows); err != nil {
		return int64(len(arg)), err
	}
	if err := removePendingExSymbolMarkerRows(q.recoverySync(), markerPath, rows); err != nil {
		return int64(len(arg)), err
	}
	if err := removeSharedSIDReservations(q.recoverySync(), allocator, rows); err != nil {
		return int64(len(arg)), err
	}
	return int64(len(arg)), nil
}

func waitForPendingQuestSymbols(ctx context.Context, q *Queries, state *Catalog, allocator *SIDAllocator,
	recoveryRoot string, arg []*Instrument, pendingRows []exSymbolRecoveryRow) (int64, error) {
	sharedMarkerPath, markerPath, err := ensurePendingExSymbolMarkers(q.recoverySync(), allocator, recoveryRoot, pendingRows)
	if err != nil {
		return 0, err
	}
	visible, err := questInstrumentsVisible(ctx, q, pendingRows)
	if err != nil {
		return int64(len(arg)), err
	}
	if !visible {
		ids := make([]int32, 0, len(pendingRows))
		for _, row := range pendingRows {
			ids = append(ids, row.ID)
		}
		log.Warn("questdb registry pending instrument rows still not visible after timeout; retain recovery marker",
			zap.Int32s("sids", ids), zap.String("marker", markerPath), zap.String("shared_marker", sharedMarkerPath))
		return int64(len(arg)), errs.NewMsg(core.ErrTimeout,
			"questdb registry pending instrument rows not visible before timeout: sids=%v", ids)
	}
	if err := cacheConfirmedQuestExSymbols(ctx, q, state, allocator, pendingRows); err != nil {
		return int64(len(arg)), err
	}
	if err := removePendingExSymbolMarkerRows(q.recoverySync(), markerPath, pendingRows); err != nil {
		return int64(len(arg)), err
	}
	if err := removeSharedSIDReservations(q.recoverySync(), allocator, pendingRows); err != nil {
		return int64(len(arg)), err
	}
	return int64(len(arg)), nil
}

func reuseQuestDBCanonicalSymbols(ctx context.Context, q *Queries, state *Catalog, arg []*Instrument) ([]*Instrument, error) {
	remaining := make([]*Instrument, 0, len(arg))
	for _, requested := range arg {
		key := instrumentKey(requested.Scope, requested.Symbol)
		item, err := queryQuestDBCanonicalSymbol(ctx, q, requested)
		if err != nil {
			return nil, fmt.Errorf("lookup instrument %s: %w", key, err)
		}
		if item == nil {
			remaining = append(remaining, requested)
			continue
		}
		if instrumentKey(item.Scope, item.Symbol) != key {
			remaining = append(remaining, requested)
			continue
		}
		if err := state.cacheExSymbolChecked(item); err != nil {
			return nil, fmt.Errorf("cache canonical instrument %s sid %d: %w", key, item.ID, err)
		}
	}
	return remaining, nil
}

type questCanonicalExSymbolReader interface {
	lookupQuestCanonicalExSymbol(ctx context.Context, scope, symbol string) (*Instrument, error)
}

func queryQuestDBCanonicalSymbol(ctx context.Context, q *Queries, requested *Instrument) (*Instrument, error) {
	if reader, ok := q.db.(questCanonicalExSymbolReader); ok {
		return reader.lookupQuestCanonicalExSymbol(ctx, requested.Scope, requested.Symbol)
	}
	row := q.db.QueryRow(ctx, `SELECT `+q.instrumentSelect()+`
FROM (SELECT * FROM instrument_q
  LATEST BY sid)
WHERE scope = $1 AND symbol = $2 AND coalesce(is_deleted, false) = false
ORDER BY sid
LIMIT 1`,
		requested.Scope, requested.Symbol)
	item, err := scanInstrument(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return item, nil
}

func cacheConfirmedQuestExSymbols(ctx context.Context, q *Queries, state *Catalog, allocator *SIDAllocator, rows []exSymbolRecoveryRow) error {
	for _, expected := range rows {
		item, err := questInstrumentBySID(ctx, q, expected.ID)
		if err != nil {
			return fmt.Errorf("confirm instrument sid %d after visibility wait: %w", expected.ID, err)
		}
		if !expected.matches(item) {
			return fmt.Errorf("confirm instrument sid %d metadata mismatch after visibility wait", expected.ID)
		}
		if err := state.validateReservedSymbol(item); err != nil {
			return fmt.Errorf("cache confirmed instrument sid %d: %w", expected.ID, err)
		}
		if err := allocator.markSIDConfirmed(instrumentKey(item.Scope, item.Symbol), item.ID); err != nil {
			return fmt.Errorf("confirm instrument sid %d reservation: %w", expected.ID, err)
		}
		if err := state.cacheExSymbolChecked(item); err != nil {
			return fmt.Errorf("cache confirmed instrument sid %d: %w", expected.ID, err)
		}
	}
	return nil
}

func ensurePendingExSymbolMarkers(rs recoverySync, allocator *SIDAllocator, recoveryRoot string, rows []exSymbolRecoveryRow) (string, string, error) {
	if len(rows) == 0 {
		return "", "", nil
	}
	rows = append([]exSymbolRecoveryRow(nil), rows...)
	var now time.Time
	for _, row := range rows {
		if row.WriteTS.IsZero() {
			var err error
			now, err = reserveQuestMetadataVersions(context.Background(), rs, compactProcessLockRootForAllocator(allocator), instrumentTableQ, len(rows), time.Time{}, nil)
			if err != nil {
				return "", "", err
			}
			break
		}
	}
	for i := range rows {
		if rows[i].WriteTS.IsZero() {
			rows[i].WriteTS = now.Add(time.Duration(i) * time.Microsecond)
		}
		if rows[i].Inserted == nil {
			inserted := false
			rows[i].Inserted = &inserted
		}
	}
	sharedMarkerPath, err := publishSharedSIDReservations(rs, allocator, rows)
	if err != nil {
		return "", "", err
	}
	markerPath, err := findPendingExSymbolMarkerAcrossRoots(rs,
		recoveryRootsForAllocator(allocator, recoveryRoot), allocator.Namespace(), rows)
	if err != nil {
		return "", "", err
	}
	if markerPath == "" {
		markerPath, err = writePendingExSymbolMarkerForNamespace(rs, recoveryRoot, allocator.Namespace(), rows)
		if err != nil {
			return "", "", err
		}
	}
	reservations := make([]sidReservation, 0, len(rows))
	for _, row := range rows {
		reservations = append(reservations, sidReservation{
			key: instrumentKey(row.Scope, row.Symbol),
			id:  row.ID,
		})
	}
	if err := allocator.reservePendingSIDBatch(reservations); err != nil {
		return "", "", fmt.Errorf("reserve pending instrument SIDs: %w", err)
	}
	return sharedMarkerPath, markerPath, nil
}

func reuseReservedAddSymbols(state *Catalog, allocator *SIDAllocator, arg []*Instrument) ([]*Instrument, []exSymbolRecoveryRow, error) {
	newArg := make([]*Instrument, 0, len(arg))
	pendingRows := make([]exSymbolRecoveryRow, 0, len(arg))
	seen := make(map[string]*Instrument, len(arg))
	for _, item := range arg {
		key := instrumentKey(item.Scope, item.Symbol)
		if previous, ok := seen[key]; ok {
			if !previous.SameFacts(item) {
				return nil, nil, fmt.Errorf("duplicate add symbol identity %s has conflicting metadata", key)
			}
			continue
		}
		seen[key] = item
		// A pending QuestDB write already owns this logical symbol. Reuse its
		// SID before allocating another one, even before WAL visibility catches
		// up and promotes the reservation to confirmed.
		if sid := allocator.reservationSID(key); sid > 0 {
			if allocator.reservedSID(key) == sid {
				requested := instrumentWithID(sid, item)
				if current := state.Get(item.Scope, item.Symbol); current != nil {
					if !sameExSymbolSnapshot(current, requested) {
						return nil, nil, fmt.Errorf("add symbol identity %s reservation sid %d conflicts with canonical metadata", key, sid)
					}
					continue
				}
				if err := state.validateReservedSymbol(requested); err != nil {
					return nil, nil, fmt.Errorf("add symbol identity %s reservation sid %d conflicts with state: %w", key, sid, err)
				}
				if err := state.cacheExSymbolChecked(requested); err != nil {
					return nil, nil, fmt.Errorf("cache reserved instrument %s sid %d: %w", key, sid, err)
				}
				continue
			}
			requested := instrumentWithID(sid, item)
			if current := state.Get(item.Scope, item.Symbol); current != nil {
				if !sameExSymbolSnapshot(current, requested) {
					return nil, nil, fmt.Errorf("add symbol identity %s pending sid %d conflicts with canonical metadata", key, sid)
				}
			}
			if err := state.validateReservedSymbol(requested); err != nil {
				return nil, nil, fmt.Errorf("add symbol identity %s pending sid %d conflicts with state: %w", key, sid, err)
			}
			pendingRows = append(pendingRows, pendingExSymbolRows([]*Instrument{item}, []int32{sid})[0])
			continue
		}
		if current := state.Get(item.Scope, item.Symbol); current != nil {
			requested := instrumentWithID(current.ID, item)
			if !sameExSymbolSnapshot(current, requested) {
				return nil, nil, fmt.Errorf("add symbol identity %s conflicts with canonical metadata", key)
			}
			continue
		}
		newArg = append(newArg, item)
	}
	return newArg, pendingRows, nil
}

func instrumentWithID(id int32, item *Instrument) *Instrument {
	next := item.Clone()
	next.ID = id
	next.normalize()
	return next
}

func queryMaxSidFromQDB(ctx context.Context, db DBTX) (int32, error) {
	var maxVal *int32
	row := db.QueryRow(ctx, `SELECT max(sid) FROM instrument_q`)
	if err := row.Scan(&maxVal); err != nil {
		return 0, err
	}
	if maxVal == nil {
		return 0, nil
	}
	return *maxVal, nil
}

func (q *Queries) SetListMS(ctx context.Context, arg SetListMSParams) error {
	state, err := q.requireSymbolState()
	if err != nil {
		return err
	}
	return q.setListMS(ctx, state, arg, nil)
}

func (q *CatalogQueries) SetListMS(ctx context.Context, arg SetListMSParams) error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.symbolState()
	if state == nil {
		return fmt.Errorf("explicit storage requires an explicit symbol state")
	}
	return q.Queries.setListMS(ctx, state, arg, nil)
}

func (q *Queries) setListMS(ctx context.Context, state *Catalog, arg SetListMSParams, base *Instrument) error {
	_, err := q.updateInstrument(ctx, state, arg.ID, base, func(next *Instrument) {
		next.ListMs, next.DelistMs = arg.ListMs, arg.DelistMs
	})
	return err
}

func (q *Queries) SetAggRules(ctx context.Context, arg SetAggRulesParams) error {
	state, err := q.requireSymbolState()
	if err != nil {
		return err
	}
	return q.setAggRules(ctx, state, arg)
}

func (q *CatalogQueries) SetAggRules(ctx context.Context, arg SetAggRulesParams) error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.symbolState()
	if state == nil {
		return fmt.Errorf("explicit storage requires an explicit symbol state")
	}
	return q.Queries.setAggRules(ctx, state, arg)
}

func (q *Queries) setAggRules(ctx context.Context, state *Catalog, arg SetAggRulesParams) error {
	_, err := q.updateInstrument(ctx, state, arg.ID, nil, func(next *Instrument) {
		next.AggRules = arg.AggRules
	})
	return err
}
