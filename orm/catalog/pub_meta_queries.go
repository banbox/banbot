package catalog

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
)

type SetListMSParams struct {
	ID       int32 `json:"id"`
	ListMs   int64 `json:"list_ms"`
	DelistMs int64 `json:"delist_ms"`
}

type SetAggRulesParams struct {
	ID       int32  `json:"id"`
	AggRules string `json:"agg_rules"`
}

func (q Store) AddInstruments(ctx context.Context, arg []*orm.Instrument) (int64, error) {
	state, err := q.requireSymbolState()
	if err != nil {
		return 0, err
	}
	return q.addSymbols(ctx, state, arg)
}

func (q *CatalogQueries) AddInstruments(ctx context.Context, arg []*orm.Instrument) (int64, error) {
	if q == nil {
		return 0, errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.SymbolState()
	if state == nil {
		return 0, fmt.Errorf("explicit storage requires an explicit symbol state")
	}
	return On(q.Queries).addSymbols(ctx, state, arg)
}

func (q Store) addSymbols(ctx context.Context, state *Catalog, arg []*orm.Instrument) (int64, error) {
	if state == nil {
		return 0, fmt.Errorf("symbol state is required")
	}
	allocator := state.SidAllocator()
	unlockEnsure := allocator.LockEnsure()
	defer unlockEnsure()
	return q.addSymbolsLocked(ctx, state, arg)
}

func (q Store) addSymbolsLocked(ctx context.Context, state *Catalog, arg []*orm.Instrument) (int64, error) {
	return q.catalogBackend().AddInstruments(ctx, q.Queries, state, arg)
}

// addSymbolsQuestDBWithRegistry keeps QuestDB as the physical catalog while a
// shared PostgreSQL registry owns logical identity. The registry operation is
// atomic; the QuestDB write remains a recoverable second phase because WAL has
// asynchronous visibility and no cross-database transaction exists.
func (q Store) addSymbolsQuestDBWithRegistry(ctx context.Context, state *Catalog,
	arg []*orm.Instrument, registry *SymbolSIDRegistry) (result int64, retErr error) {
	recoveryRoot, err := exSymbolRecoveryRoot(state)
	if err != nil {
		return 0, err
	}
	allocator := state.SidAllocator()
	unlock, err := q.Store.LockVersionedTableProcess(ctx, storage.InstrumentTableQ, compactProcessLockRootForAllocator(allocator))
	if err != nil {
		return 0, err
	}
	defer func() {
		if releaseErr := unlock(); releaseErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("release instrument table lease: %w", releaseErr))
		}
	}()
	if err := reconcileSharedSIDReservations(ctx, q.Queries, state, allocator); err != nil {
		return 0, err
	}
	for _, root := range recoveryRootsForAllocator(allocator, recoveryRoot) {
		if err := reconcilePendingExSymbolMarkersLocked(ctx, q.Queries, state, root); err != nil {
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
		if result, retErr = waitForPendingQuestSymbols(ctx, q.Queries, state, allocator, recoveryRoot, arg, pendingRows); retErr != nil {
			return result, retErr
		}
	}

	// Import pre-existing physical rows before allocating any new SID. This
	// makes first deployment against an existing instrument_q catalog preserve
	// every already published physical identity.
	missing := make([]*orm.Instrument, 0, len(newArg))
	for _, requested := range newArg {
		item, lookupErr := queryQuestDBCanonicalSymbol(ctx, q.Queries, requested)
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
	physicalMax, err := queryMaxSidFromQDB(ctx, q.DB)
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
	now, err := q.ReserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(allocator), storage.InstrumentTableQ, len(reservations), floor)
	if err != nil {
		return 0, err
	}
	rows := make([]ExSymbolRecoveryRow, len(reservations))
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
		rows[i] = ExSymbolRecoveryRow{Instrument: *item.Clone(), WriteTS: writeTS}
		rows[i].Ver = writeTS.UnixMicro()
	}
	sharedMarkerPath, markerPath, err := ensurePendingExSymbolMarkers(q.RecoverySync(), allocator, recoveryRoot, rows)
	if err != nil {
		return 0, err
	}
	for i := range reservations {
		if err := insertInstrumentQuest(ctx, q.DB, &rows[i].Instrument, rows[i].WriteTS, false); err != nil {
			return int64(i), err
		}
		if err := markPendingExSymbolRowInserted(q.RecoverySync(), markerPath, rows[i]); err != nil {
			return int64(i + 1), err
		}
		if err := markPendingExSymbolRowInserted(q.RecoverySync(), sharedMarkerPath, rows[i]); err != nil {
			return int64(i + 1), err
		}
	}
	visible, err := questInstrumentsVisible(ctx, q.Queries, rows)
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
	if err := cacheConfirmedQuestExSymbols(ctx, q.Queries, state, allocator, rows); err != nil {
		return int64(len(arg)), err
	}
	if err := removePendingExSymbolMarkerRows(q.RecoverySync(), markerPath, rows); err != nil {
		return int64(len(arg)), err
	}
	if err := removeSharedSIDReservations(q.RecoverySync(), allocator, rows); err != nil {
		return int64(len(arg)), err
	}
	return int64(len(arg)), nil
}

func waitForPendingQuestSymbols(ctx context.Context, q *storage.Queries, state *Catalog, allocator *SIDAllocator,
	recoveryRoot string, arg []*orm.Instrument, pendingRows []ExSymbolRecoveryRow) (int64, error) {
	sharedMarkerPath, markerPath, err := ensurePendingExSymbolMarkers(q.RecoverySync(), allocator, recoveryRoot, pendingRows)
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
	if err := removePendingExSymbolMarkerRows(q.RecoverySync(), markerPath, pendingRows); err != nil {
		return int64(len(arg)), err
	}
	if err := removeSharedSIDReservations(q.RecoverySync(), allocator, pendingRows); err != nil {
		return int64(len(arg)), err
	}
	return int64(len(arg)), nil
}

func reuseQuestDBCanonicalSymbols(ctx context.Context, q *storage.Queries, state *Catalog, arg []*orm.Instrument) ([]*orm.Instrument, error) {
	remaining := make([]*orm.Instrument, 0, len(arg))
	for _, requested := range arg {
		key := orm.InstrumentKey(requested.Scope, requested.Symbol)
		item, err := queryQuestDBCanonicalSymbol(ctx, q, requested)
		if err != nil {
			return nil, fmt.Errorf("lookup instrument %s: %w", key, err)
		}
		if item == nil {
			remaining = append(remaining, requested)
			continue
		}
		if orm.InstrumentKey(item.Scope, item.Symbol) != key {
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
	LookupQuestCanonicalExSymbol(ctx context.Context, scope, symbol string) (*orm.Instrument, error)
}

func queryQuestDBCanonicalSymbol(ctx context.Context, q *storage.Queries, requested *orm.Instrument) (*orm.Instrument, error) {
	if reader, ok := q.DB.(questCanonicalExSymbolReader); ok {
		return reader.LookupQuestCanonicalExSymbol(ctx, requested.Scope, requested.Symbol)
	}
	row := q.DB.QueryRow(ctx, `SELECT `+On(q).instrumentSelect()+`
FROM (SELECT * FROM instrument_q
  LATEST BY sid)
WHERE scope = $1 AND symbol = $2 AND coalesce(is_deleted, false) = false
ORDER BY sid
LIMIT 1`,
		requested.Scope, requested.Symbol)
	item, err := orm.ScanInstrument(row)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		return nil, err
	}
	return item, nil
}

func cacheConfirmedQuestExSymbols(ctx context.Context, q *storage.Queries, state *Catalog, allocator *SIDAllocator, rows []ExSymbolRecoveryRow) error {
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
		if err := allocator.markSIDConfirmed(orm.InstrumentKey(item.Scope, item.Symbol), item.ID); err != nil {
			return fmt.Errorf("confirm instrument sid %d reservation: %w", expected.ID, err)
		}
		if err := state.cacheExSymbolChecked(item); err != nil {
			return fmt.Errorf("cache confirmed instrument sid %d: %w", expected.ID, err)
		}
	}
	return nil
}

func ensurePendingExSymbolMarkers(rs storage.RecoverySync, allocator *SIDAllocator, recoveryRoot string, rows []ExSymbolRecoveryRow) (string, string, error) {
	if len(rows) == 0 {
		return "", "", nil
	}
	rows = append([]ExSymbolRecoveryRow(nil), rows...)
	var now time.Time
	for _, row := range rows {
		if row.WriteTS.IsZero() {
			var err error
			now, err = storage.ReserveQuestMetadataVersions(context.Background(), rs, compactProcessLockRootForAllocator(allocator), storage.InstrumentTableQ, len(rows), time.Time{}, nil)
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
			key: orm.InstrumentKey(row.Scope, row.Symbol),
			id:  row.ID,
		})
	}
	if err := allocator.reservePendingSIDBatch(reservations); err != nil {
		return "", "", fmt.Errorf("reserve pending instrument SIDs: %w", err)
	}
	return sharedMarkerPath, markerPath, nil
}

func reuseReservedAddSymbols(state *Catalog, allocator *SIDAllocator, arg []*orm.Instrument) ([]*orm.Instrument, []ExSymbolRecoveryRow, error) {
	newArg := make([]*orm.Instrument, 0, len(arg))
	pendingRows := make([]ExSymbolRecoveryRow, 0, len(arg))
	seen := make(map[string]*orm.Instrument, len(arg))
	for _, item := range arg {
		key := orm.InstrumentKey(item.Scope, item.Symbol)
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
			if allocator.ReservedSID(key) == sid {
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
			pendingRows = append(pendingRows, pendingExSymbolRows([]*orm.Instrument{item}, []int32{sid})[0])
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

func instrumentWithID(id int32, item *orm.Instrument) *orm.Instrument {
	next := item.Clone()
	next.ID = id
	next.Normalize()
	return next
}

func queryMaxSidFromQDB(ctx context.Context, db storage.DBTX) (int32, error) {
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

func (q Store) SetListMS(ctx context.Context, arg SetListMSParams) error {
	state, err := q.requireSymbolState()
	if err != nil {
		return err
	}
	return q.SetListMSWithBase(ctx, state, arg, nil)
}

func (q *CatalogQueries) SetListMS(ctx context.Context, arg SetListMSParams) error {
	if q == nil {
		return errs.NewMsg(core.ErrBadConfig, "symbol query is required")
	}
	state := q.SymbolState()
	if state == nil {
		return fmt.Errorf("explicit storage requires an explicit symbol state")
	}
	return On(q.Queries).SetListMSWithBase(ctx, state, arg, nil)
}

func (q Store) SetListMSWithBase(ctx context.Context, state *Catalog, arg SetListMSParams, base *orm.Instrument) error {
	_, err := q.updateInstrument(ctx, state, arg.ID, base, func(next *orm.Instrument) {
		next.ListMs, next.DelistMs = arg.ListMs, arg.DelistMs
	})
	return err
}

func (q Store) SetAggRules(ctx context.Context, arg SetAggRulesParams) error {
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
	state := q.SymbolState()
	if state == nil {
		return fmt.Errorf("explicit storage requires an explicit symbol state")
	}
	return On(q.Queries).setAggRules(ctx, state, arg)
}

func (q Store) setAggRules(ctx context.Context, state *Catalog, arg SetAggRulesParams) error {
	_, err := q.updateInstrument(ctx, state, arg.ID, nil, func(next *orm.Instrument) {
		next.AggRules = arg.AggRules
	})
	return err
}
