package catalog

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// pg_queries.go implements TimescaleDB-specific query operations.
// All functions here are only called when IsQuestDB == false.

// pgAddInstrumentSQL inserts a new instrument, or returns the stored row when (scope, symbol) already exists,
// and records the first version of a newly inserted one, in one statement. The sid comes from instrument_sid_seq.
var pgAddInstrumentSQL = func() string {
	cols := orm.InstrumentColumns[len("sid, "):]
	params := strings.TrimSuffix(orm.InstrumentParams, ", $36")
	return `WITH ins AS (
  INSERT INTO instrument AS e (` + cols + `)
  VALUES (` + params + `)
  ON CONFLICT (scope, symbol) DO UPDATE SET scope = e.scope
  RETURNING ` + orm.InstrumentColumns + `, (xmax = 0) AS inserted
), ver AS (
  INSERT INTO instrument_ver (` + orm.InstrumentColumns + `)
  SELECT ` + orm.InstrumentColumns + ` FROM ins WHERE inserted
  ON CONFLICT DO NOTHING
)
SELECT ` + orm.InstrumentColumns + ` FROM ins`
}()

func (q Store) addSymbolsPg(ctx context.Context, state *Catalog, arg []*orm.Instrument) (result int64, retErr error) {
	if len(arg) == 0 {
		return 0, nil
	}
	if state == nil {
		return 0, fmt.Errorf("instrument catalog is required")
	}
	if !isProductionDBHandle(q.DB) {
		return q.addSymbolsPgCompatibility(ctx, state, arg)
	}
	for i, s := range arg {
		item := s.Clone()
		item.Normalize()
		args, err := orm.InstrumentArgs(item, time.Now().UnixMicro())
		if err != nil {
			return int64(i), err
		}
		stored, err := orm.ScanInstrument(q.DB.QueryRow(ctx, pgAddInstrumentSQL, args[1:]...))
		if err != nil {
			return int64(i), err
		}
		key := stored.Key()
		if err := state.SidAllocator().reserveSIDBatch([]sidReservation{{key: key, id: stored.ID}}); err != nil {
			return int64(i), fmt.Errorf("reserve persisted instrument %s sid %d: %w", key, stored.ID, err)
		}
		if err := state.cacheExSymbolChecked(stored); err != nil {
			return int64(i), fmt.Errorf("cache persisted instrument %s sid %d: %w", key, stored.ID, err)
		}
	}
	return int64(len(arg)), nil
}

// addSymbolsPgCompatibility keeps in-memory DB doubles useful. Real database handles always use the
// sequence-backed path above; this fallback is never a source of production persistence guarantees.
func (q Store) addSymbolsPgCompatibility(ctx context.Context, state *Catalog, arg []*orm.Instrument) (result int64, retErr error) {
	allocator := state.SidAllocator()
	release, err := q.catalogBackend().ReservationLease(ctx, q.Queries, allocator)
	if err != nil {
		return 0, err
	}
	defer func() {
		if releaseErr := release(); releaseErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("release instrument SID lease: %w", releaseErr))
		}
	}()
	dbMax, err := queryMaxSidFromPg(ctx, q.DB)
	if err != nil {
		return 0, err
	}
	prepareSymbolSIDAllocation(allocator, state, dbMax)
	for i, s := range arg {
		item := s.Clone()
		item.Normalize()
		item.ID = nextSymbolSID(allocator, state)
		args, err := orm.InstrumentArgs(item, time.Now().UnixMicro())
		if err != nil {
			return int64(i), err
		}
		stored, err := orm.ScanInstrument(q.DB.QueryRow(ctx, `INSERT INTO instrument (`+orm.InstrumentColumns+`)
	VALUES (`+orm.InstrumentParams+`)
	ON CONFLICT (scope, symbol) DO UPDATE SET scope = instrument.scope
	RETURNING `+orm.InstrumentColumns, args...))
		if err != nil {
			return int64(i), err
		}
		key := stored.Key()
		if err := allocator.reserveSIDBatch([]sidReservation{{key: key, id: stored.ID}}); err != nil {
			return int64(i), fmt.Errorf("reserve persisted instrument %s sid %d: %w", key, stored.ID, err)
		}
		if err := state.cacheExSymbolChecked(stored); err != nil {
			return int64(i), fmt.Errorf("cache persisted instrument %s sid %d: %w", key, stored.ID, err)
		}
	}
	return int64(len(arg)), nil
}

func isProductionDBHandle(db storage.DBTX) bool {
	switch db.(type) {
	case *storage.SubQueries, *pgxpool.Pool, *pgxpool.Conn, *pgx.Conn, pgx.Tx:
		return true
	default:
		return false
	}
}

func queryMaxSidFromPg(ctx context.Context, db storage.DBTX) (int32, error) {
	var maxVal *int32
	row := db.QueryRow(ctx, `SELECT max(sid) FROM instrument`)
	if err := row.Scan(&maxVal); err != nil {
		return 0, err
	}
	if maxVal == nil {
		return 0, nil
	}
	return *maxVal, nil
}
