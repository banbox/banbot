package catalog

import (
	"context"
	"fmt"
	"time"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/storage"
)

// pgCatalog is the instrument-master side of the pg backend.
type pgCatalog struct{ *storage.PgBackend }

func (b pgCatalog) InstrumentSelect() string { return orm.InstrumentColumns }

func (pgCatalog) SeriesCountSQL() string { return "SELECT count(*) FROM sranges WHERE sid = $1" }

func (b pgCatalog) ListScopesSQL() string {
	return `SELECT DISTINCT scope FROM instrument ORDER BY scope`
}

func (b pgCatalog) ListInstrumentsSQL(f InstrumentFilter) (string, []any) {
	var args []any
	sqlText := `SELECT ` + orm.InstrumentColumns + ` FROM instrument`
	if conds := f.conds(&args, true); conds != "" {
		sqlText += ` WHERE ` + conds
	}
	return sqlText + ` ORDER BY sid`, args
}

func (b pgCatalog) ScopeAssetCountsSQL() string {
	return `SELECT scope, coalesce(asset, ''), count(*) FROM instrument GROUP BY scope, asset ORDER BY scope, asset`
}

func (b pgCatalog) InstrumentVersionTable() string { return "instrument_ver" }

func (b pgCatalog) CurrentInstrument(ctx context.Context, q *storage.Queries, sid int32) (*orm.Instrument, error) {
	return On(q).pgInstrumentBySID(ctx, sid)
}

func (b pgCatalog) WriteInstrumentVersion(ctx context.Context, q *storage.Queries, _ *Catalog, cur, next *orm.Instrument, publish func() error) (bool, error) {
	next.Ver = max(time.Now().UnixMicro(), cur.Ver+1)
	args, err := orm.InstrumentArgs(next, next.Ver)
	if err != nil {
		return false, err
	}
	if _, err := q.DB.Exec(ctx, pgUpdateInstrumentSQL, args...); err != nil {
		return false, err
	}
	return true, publish()
}

func (b pgCatalog) WriteInstrumentVersions(ctx context.Context, q *storage.Queries, _ *Catalog, todo []*orm.Instrument, _ int64, publish func(*orm.Instrument) error) (int, error) {
	for i, next := range todo {
		next.Ver = max(time.Now().UnixMicro(), next.Ver+1)
		args, err := orm.InstrumentArgs(next, next.Ver)
		if err != nil {
			return i, err
		}
		if _, err := q.DB.Exec(ctx, pgUpdateInstrumentSQL, args...); err != nil {
			return i, err
		}
		if err := publish(next); err != nil {
			return i + 1, err
		}
	}
	return len(todo), nil
}

func (b pgCatalog) DeleteInstrument(ctx context.Context, q *storage.Queries, state *Catalog, sid int32) error {
	cur, err := On(q).pgInstrumentBySID(ctx, sid)
	if err != nil || cur == nil {
		return err
	}
	cur.Ver = max(time.Now().UnixMicro(), cur.Ver+1)
	args, err := orm.InstrumentArgs(cur, cur.Ver)
	if err != nil {
		return err
	}
	if _, err := q.DB.Exec(ctx, `WITH v AS (INSERT INTO instrument_ver (`+orm.InstrumentColumns+`, is_deleted)
VALUES (`+orm.InstrumentParams+`, true) RETURNING sid)
DELETE FROM instrument WHERE sid = (SELECT sid FROM v)`, args...); err != nil {
		return err
	}
	state.forget(sid)
	return nil
}

func (b pgCatalog) WriteAliases(ctx context.Context, q *storage.Queries, state *Catalog, aliases []*orm.SymbolAlias, del bool) error {
	for _, a := range aliases {
		var err error
		if del {
			_, err = q.DB.Exec(ctx, `DELETE FROM symbol_alias WHERE source = $1 AND raw_id = $2 AND start_ms = $3`, a.Source, a.RawID, a.StartMs)
		} else {
			_, err = q.DB.Exec(ctx, `INSERT INTO symbol_alias (source, raw_id, start_ms, sid, end_ms)
VALUES ($1, $2, $3, $4, $5)
ON CONFLICT (source, raw_id, start_ms) DO UPDATE SET sid = EXCLUDED.sid, end_ms = EXCLUDED.end_ms`,
				a.Source, a.RawID, a.StartMs, a.Sid, a.EndMs)
		}
		if err != nil {
			return err
		}
		state.applyAlias(a, del)
	}
	return nil
}

func (b pgCatalog) ReservationLease(ctx context.Context, q *storage.Queries, allocator *SIDAllocator) (func() error, error) {
	return acquireLocalSIDReservationLease(q.RecoverySync(), ctx, allocator, false)
}

func (b pgCatalog) WriteRuleVersion(ctx context.Context, q *storage.Queries, ins *orm.Instrument) error {
	args, err := orm.InstrumentArgs(ins, ins.Ver)
	if err != nil {
		return err
	}
	_, err = q.DB.Exec(ctx, pgInsertRuleVersionSQL, args...)
	return err
}

func (b pgCatalog) AwaitRuleVersions(context.Context, *storage.Queries, []*orm.Instrument) error {
	return nil
}

// AddInstruments: the SIDs come from the sequence-backed instrument table.
func (b pgCatalog) AddInstruments(ctx context.Context, q *storage.Queries, state *Catalog, arg []*orm.Instrument) (int64, error) {
	if len(arg) == 0 {
		return 0, nil
	}
	allocator := state.SidAllocator()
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
	result, err := On(q).addSymbolsPg(ctx, state, newArg)
	if err != nil {
		return result, err
	}
	return int64(len(arg)), nil
}
