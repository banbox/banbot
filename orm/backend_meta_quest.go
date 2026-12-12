package orm

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
)

func (b *questBackend) WriteCycle(ctx context.Context, q *Queries, spec *TableSpec, _ any, what string,
	plan func(r *Queries) (func(w *Queries) (int, *errs.Error), error)) (int, *errs.Error) {
	release, err := b.BeginWrite(ctx, q, spec, what)
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	defer release()
	write, err := plan(q)
	if err != nil {
		return 0, NewDbErr(core.ErrDbReadFail, err)
	}
	if write == nil {
		return 0, nil
	}
	return write(q)
}

func (b *questBackend) DeleteWhere(context.Context, *Queries, *TableSpec, CurrentFilter) (bool, error) {
	return false, nil
}

func (b *questBackend) FingerprintSQL(spec *TableSpec) string {
	return `SELECT count(), cast(max(ts) as long) FROM ` + spec.Quest
}

func (b *questBackend) TimeArg(ms int64) any { return time.UnixMilli(ms).UTC() }

func (b *questBackend) TimeScan() (any, func() int64) {
	var ts time.Time
	return &ts, func() int64 { return ts.UnixMilli() }
}

func (b *questBackend) JSONFloat(col, name string) string {
	return "json_extract(" + col + ", '$." + name + "')::double"
}

func (b *questBackend) JSONSelect(col string) string { return col }

func (b *questBackend) JSONParam(n int) string { return "$" + strconv.Itoa(n) }

func (b *questBackend) InsertIgnoreTail(string) string { return "" }

func (b *questBackend) InWriteTx(_ context.Context, q *Queries, fn func(w *Queries) error) error {
	return fn(q)
}

func (b *questBackend) AwaitApplied(ctx context.Context, q *Queries, table, what string) error {
	return waitForQuestWalApplied(ctx, q, table, what)
}

func (b *questBackend) AwaitRow(ctx context.Context, q *Queries, table, where string, args []any, timeoutErr func() error) error {
	ok, err := q.waitRead(ctx, func() (bool, error) {
		var n int64
		err := q.db.QueryRow(ctx, "SELECT count() FROM "+table+" WHERE "+where, args...).Scan(&n)
		if err != nil {
			if errors.Is(err, pgx.ErrNoRows) {
				return false, nil
			}
			return false, err
		}
		return n > 0, nil
	})
	if err != nil {
		return err
	}
	if !ok {
		return timeoutErr()
	}
	return nil
}

// FinAsOfSQL: LATEST ON ts PARTITION BY sid, period_end, period over the rows with ts <= T yields the visible
// version of every period; the caller picks the current period of each instrument while reading. (An ASOF JOIN
// of a time grid against the table would return the row published last, which is a restated old period whenever
// one was published after the current report, so it is not used.)
func (b *questBackend) FinAsOfSQL(cols, table, periodIn string, args []any, lower bool, sids []int32, inline bool) (string, []any) {
	lowerC, sidIn := "", ""
	if lower {
		lowerC = " AND ts >= $2"
	}
	if inline {
		sidIn = " AND sid IN (" + buildIntList(sids) + ")"
	}
	return "SELECT " + cols + " FROM " + table + " WHERE ts <= $1" + lowerC + " AND " + periodIn + sidIn +
		" LATEST ON ts PARTITION BY sid, period_end, period", args
}

// TimeWindowStats reads count and max separately: max(ts) over no rows yields no row on QuestDB.
func (b *questBackend) TimeWindowStats(ctx context.Context, q *Queries, table, where string, args []any) (rows, lastMS int64, err error) {
	if err = q.db.QueryRow(ctx, "SELECT count() FROM "+table+where, args...).Scan(&rows); err != nil || rows == 0 {
		return rows, 0, err
	}
	res, err := q.db.Query(ctx, "SELECT ts FROM "+table+where+" ORDER BY ts DESC LIMIT 1", args...)
	if err != nil {
		return rows, 0, err
	}
	defer res.Close()
	for res.Next() {
		var ts time.Time
		if err := res.Scan(&ts); err != nil {
			return rows, 0, err
		}
		lastMS = ts.UnixMilli()
	}
	return rows, lastMS, res.Err()
}

func (b *questBackend) InstrumentSelect() string {
	return strings.Replace(instrumentColumns, "sid, ts,", "sid, cast(ts as long) ts,", 1)
}

func (b *questBackend) ListScopesSQL() string {
	return `SELECT DISTINCT scope
FROM (SELECT * FROM instrument_q
  LATEST BY sid)
WHERE coalesce(is_deleted, false) = false
ORDER BY scope`
}

func (b *questBackend) ListInstrumentsSQL(scope string) (string, []any) {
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

func (b *questBackend) InstrumentVersionTable() string { return instrumentTableQ }

func (b *questBackend) CurrentInstrument(ctx context.Context, q *Queries, sid int32) (*Instrument, error) {
	return waitForQuestInstrumentVisible(ctx, q, sid)
}

func (b *questBackend) WriteInstrumentVersion(ctx context.Context, q *Queries, state *Catalog, cur, next *Instrument, publish func() error) (bool, error) {
	ts, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.sidAllocator()), instrumentTableQ, 1, cur.VerTime())
	if err != nil {
		return false, err
	}
	next.Ver = ts.UnixMicro()
	if err := insertInstrumentQuest(ctx, q.db, next, ts, false); err != nil {
		return false, err
	}
	if err := publish(); err != nil {
		return true, err
	}
	return true, waitForQuestInstrumentTimestampVisible(ctx, q, next.ID, ts)
}

func (b *questBackend) WriteInstrumentVersions(ctx context.Context, q *Queries, state *Catalog, todo []*Instrument, floor int64, publish func(*Instrument) error) (int, error) {
	start, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.sidAllocator()),
		instrumentTableQ, len(todo), time.UnixMicro(floor).UTC())
	if err != nil {
		return 0, err
	}
	stamps := make([]time.Time, len(todo))
	for i, next := range todo {
		stamps[i] = start.Add(time.Duration(i) * time.Microsecond)
		next.Ver = stamps[i].UnixMicro()
		if err := insertInstrumentQuest(ctx, q.db, next, stamps[i], false); err != nil {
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

func (b *questBackend) DeleteInstrument(ctx context.Context, q *Queries, state *Catalog, sid int32) error {
	cur, err := waitForQuestInstrumentVisible(ctx, q, sid)
	if err != nil {
		return err
	}
	ts, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.sidAllocator()), instrumentTableQ, 1, cur.VerTime())
	if err != nil {
		return err
	}
	if err := insertInstrumentQuest(ctx, q.db, cur, ts, true); err != nil {
		return err
	}
	state.forget(sid)
	return waitForQuestInstrumentTimestampVisible(ctx, q, sid, ts)
}

func (b *questBackend) WriteAliases(ctx context.Context, q *Queries, state *Catalog, aliases []*SymbolAlias, del bool) error {
	ts, err := q.reserveMetadataVersionsAtRoot(ctx, compactProcessLockRootForAllocator(state.sidAllocator()), aliasTableQ, len(aliases), time.Time{})
	if err != nil {
		return err
	}
	last := ts
	for i, a := range aliases {
		last = ts.Add(time.Duration(i) * time.Microsecond)
		if _, err := q.db.Exec(ctx, `INSERT INTO symbol_alias_q (ts, source, raw_id, start_ms, sid, end_ms, is_deleted)
VALUES ($1, $2, $3, $4, $5, $6, $7)`, last, a.Source, a.RawID, a.StartMs, a.Sid, a.EndMs, del); err != nil {
			return err
		}
		state.applyAlias(a, del)
	}
	return waitForQuestTimestampVisible(ctx, q, `SELECT max(ts) FROM symbol_alias_q`, nil, last, func() error {
		return errs.NewMsg(core.ErrDbReadFail, "questdb row version not visible before timeout: table=symbol_alias_q rows=%d", len(aliases))
	})
}

func (b *questBackend) ReservationLease(ctx context.Context, q *Queries, allocator *SIDAllocator) (func() error, error) {
	return acquireLocalSIDReservationLease(q.recoverySync(), ctx, allocator, true)
}

func (b *questBackend) WriteRuleVersion(ctx context.Context, q *Queries, ins *Instrument) error {
	return insertInstrumentQuest(ctx, q.db, ins, time.UnixMicro(ins.Ver).UTC(), false)
}

func (b *questBackend) AwaitRuleVersions(ctx context.Context, q *Queries, written []*Instrument) error {
	for _, ins := range written {
		sid, want := ins.ID, time.UnixMicro(ins.Ver).UTC()
		err := waitForQuestTimestampVisible(ctx, q, `SELECT max(ts) FROM instrument_q WHERE sid = $1 AND ts = $2`,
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
func (b *questBackend) AddInstruments(ctx context.Context, q *Queries, state *Catalog, arg []*Instrument) (result int64, retErr error) {
	allocator := state.sidAllocator()
	if registry := allocator.SIDRegistry(); registry != nil {
		return q.addSymbolsQuestDBWithRegistry(ctx, state, arg, registry)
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
