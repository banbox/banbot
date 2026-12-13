package catalog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// questCatalog is the instrument-master side of the quest backend.
type questCatalog struct{ *storage.QuestBackend }

func (b questCatalog) InstrumentSelect() string {
	return strings.Replace(orm.InstrumentColumns, "sid, ts,", "sid, cast(ts as long) ts,", 1)
}

func (b questCatalog) ListScopesSQL() string {
	return `SELECT DISTINCT scope
FROM (SELECT * FROM instrument_q
  LATEST BY sid)
WHERE coalesce(is_deleted, false) = false
ORDER BY scope`
}

func (b questCatalog) ListInstrumentsSQL(scope string) (string, []any) {
	sqlText := `SELECT ` + b.InstrumentSelect() + `
FROM (SELECT * FROM instrument_q
  LATEST BY sid)
WHERE coalesce(is_deleted, false) = false`
	var args []any
	if scope != "" {
		sqlText += ` AND scope = $1`
		args = []any{scope}
	}
	return sqlText + `
ORDER BY sid`, args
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
		return errs.NewMsg(core.ErrDbReadFail, "questdb row version not visible before timeout: table=symbol_alias_q rows=%d", len(aliases))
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
			q.RecoverySync(), allocator, recoveryRoot, pendingRows)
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
			key := orm.InstrumentKey(row.Scope, row.Symbol)
			if allocator.PendingSID(key) != 0 {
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
	dbMax, err := queryMaxSidFromQDB(ctx, q.DB)
	if err != nil {
		return 0, err
	}
	prepareSymbolSIDAllocation(allocator, state, dbMax)
	now, err := q.ReserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(allocator), storage.InstrumentTableQ, len(newArg), time.Time{})
	if err != nil {
		return 0, err
	}
	ids := make([]int32, len(newArg))
	for i := range newArg {
		key := orm.InstrumentKey(newArg[i].Scope, newArg[i].Symbol)
		if pendingID := allocator.PendingSID(key); pendingID > 0 {
			ids[i] = pendingID
		} else {
			ids[i] = nextSymbolSID(allocator, state)
		}
	}
	pendingRows = pendingExSymbolRows(newArg, ids)
	for i := range pendingRows {
		pendingRows[i].WriteTS = now.Add(time.Duration(i) * time.Microsecond)
	}
	sharedMarkerPath, markerPath, err := ensurePendingExSymbolMarkers(q.RecoverySync(), allocator, recoveryRoot, pendingRows)
	if err != nil {
		return 0, err
	}
	for i := range newArg {
		pendingRows[i].Ver = pendingRows[i].WriteTS.UnixMicro()
		if err := insertInstrumentQuest(ctx, q.DB, &pendingRows[i].Instrument, pendingRows[i].WriteTS, false); err != nil {
			return int64(i), err
		}
		if err := markPendingExSymbolRowInserted(q.RecoverySync(), markerPath, pendingRows[i]); err != nil {
			return int64(i + 1), err
		}
		if err := markPendingExSymbolRowInserted(q.RecoverySync(), sharedMarkerPath, pendingRows[i]); err != nil {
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
	if err := removePendingExSymbolMarkerRows(q.RecoverySync(), markerPath, pendingRows); err != nil {
		// Keep the marker when cleanup fails. A later recovery pass can safely
		// re-check the rows and remove it.
		return int64(len(arg)), err
	}
	if err := removeSharedSIDReservations(q.RecoverySync(), allocator, pendingRows); err != nil {
		// The QuestDB row is confirmed, but retain the shared ledger when its
		// durable cleanup fails so another writer can reconcile it safely.
		return int64(len(arg)), err
	}
	return int64(len(arg)), nil
}
