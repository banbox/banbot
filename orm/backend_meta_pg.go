package orm

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

func (b *pgBackend) WriteCycle(ctx context.Context, q *Queries, spec *TableSpec, scope any, _ string,
	plan func(r *Queries) (func(w *Queries) (int, *errs.Error), error)) (int, *errs.Error) {
	written := 0
	err := q.inPgTx(ctx, func(tx *Queries) error {
		// Serializes the writers of this scope across processes for the length of the transaction.
		if _, err := tx.db.Exec(ctx, `SELECT pg_advisory_xact_lock(hashtext('`+spec.Pg+`'), $1)`, scope); err != nil {
			return err
		}
		write, err := plan(tx)
		if err != nil || write == nil {
			return err
		}
		n, werr := write(tx)
		if werr != nil {
			return werr
		}
		written = n
		return nil
	})
	if err != nil {
		var coded *errs.Error
		if errors.As(err, &coded) {
			return 0, coded
		}
		return 0, NewDbErr(core.ErrDbExecFail, err)
	}
	return written, nil
}

func (b *pgBackend) DeleteWhere(ctx context.Context, q *Queries, spec *TableSpec, f CurrentFilter) (bool, error) {
	if spec.PgSoftDelete {
		return false, nil
	}
	var args []any
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	conds := append(renderConds(f.Keys, arg), renderConds(f.Facts, arg)...)
	_, err := q.db.Exec(ctx, "DELETE FROM "+spec.Pg+whereOf(conds), args...)
	return true, err
}

func (b *pgBackend) FingerprintSQL(spec *TableSpec) string {
	return `SELECT count(*)::bigint, sum(hashtext(` + textConcat(spec.ColNames()) + `)::bigint)::bigint FROM ` + spec.Pg
}

func (b *pgBackend) TimeArg(ms int64) any { return ms }

func (b *pgBackend) TimeScan() (any, func() int64) {
	var ts int64
	return &ts, func() int64 { return ts }
}

func (b *pgBackend) JSONFloat(col, name string) string {
	return "(" + col + "->>'" + name + "')::float8"
}

func (b *pgBackend) JSONSelect(col string) string { return col + "::text" }

func (b *pgBackend) JSONParam(n int) string { return "$" + strconv.Itoa(n) + "::jsonb" }

func (b *pgBackend) InsertIgnoreTail(keys string) string {
	return " ON CONFLICT (" + keys + ") DO NOTHING"
}

func (b *pgBackend) InWriteTx(ctx context.Context, q *Queries, fn func(w *Queries) error) error {
	return q.inPgTx(ctx, fn)
}

func (b *pgBackend) AwaitApplied(context.Context, *Queries, string, string) error { return nil }

func (b *pgBackend) AwaitRow(context.Context, *Queries, string, string, []any, func() error) error {
	return nil
}

// FinAsOfSQL: a LATERAL top-1 per instrument over the (sid, ts) primary key, ordered by period end, then
// quarter-before-annual, then publication time.
func (b *pgBackend) FinAsOfSQL(cols, table, periodIn string, args []any, lower bool, sids []int32, _ bool) (string, []any) {
	lowerF := ""
	if lower {
		lowerF = " AND f.ts >= $2"
	}
	sql := "SELECT x.* FROM unnest($" + strconv.Itoa(len(args)+1) + "::int4[]) AS s(id) CROSS JOIN LATERAL (SELECT " +
		cols + " FROM " + table + " f WHERE f.sid = s.id AND f.ts <= $1" + lowerF + " AND " + periodIn +
		" ORDER BY f.period_end DESC, (f.period = 'quarter') DESC, f.ts DESC LIMIT 1) x"
	return sql, append(args, sids)
}

func (b *pgBackend) TimeWindowStats(ctx context.Context, q *Queries, table, where string, args []any) (rows, lastMS int64, err error) {
	err = q.db.QueryRow(ctx, "SELECT count(*), coalesce(max(ts), 0) FROM "+table+where, args...).Scan(&rows, &lastMS)
	return rows, lastMS, err
}

func (b *pgBackend) InstrumentSelect() string { return instrumentColumns }

func (b *pgBackend) ListScopesSQL() string {
	return `SELECT DISTINCT scope FROM instrument ORDER BY scope`
}

func (b *pgBackend) ListInstrumentsSQL(scope string) (string, []any) {
	sqlText := `SELECT ` + instrumentColumns + ` FROM instrument`
	var args []any
	if scope != "" {
		sqlText += ` WHERE scope = $1`
		args = []any{scope}
	}
	return sqlText + ` ORDER BY sid`, args
}

func (b *pgBackend) InstrumentVersionTable() string { return "instrument_ver" }

func (b *pgBackend) CurrentInstrument(ctx context.Context, q *Queries, sid int32) (*Instrument, error) {
	return q.pgInstrumentBySID(ctx, sid)
}

func (b *pgBackend) WriteInstrumentVersion(ctx context.Context, q *Queries, _ *Catalog, cur, next *Instrument, publish func() error) (bool, error) {
	next.Ver = max(time.Now().UnixMicro(), cur.Ver+1)
	args, err := instrumentArgs(next, next.Ver)
	if err != nil {
		return false, err
	}
	if _, err := q.db.Exec(ctx, pgUpdateInstrumentSQL, args...); err != nil {
		return false, err
	}
	return true, publish()
}

func (b *pgBackend) WriteInstrumentVersions(ctx context.Context, q *Queries, _ *Catalog, todo []*Instrument, _ int64, publish func(*Instrument) error) (int, error) {
	for i, next := range todo {
		next.Ver = max(time.Now().UnixMicro(), next.Ver+1)
		args, err := instrumentArgs(next, next.Ver)
		if err != nil {
			return i, err
		}
		if _, err := q.db.Exec(ctx, pgUpdateInstrumentSQL, args...); err != nil {
			return i, err
		}
		if err := publish(next); err != nil {
			return i + 1, err
		}
	}
	return len(todo), nil
}

func (b *pgBackend) DeleteInstrument(ctx context.Context, q *Queries, state *Catalog, sid int32) error {
	cur, err := q.pgInstrumentBySID(ctx, sid)
	if err != nil || cur == nil {
		return err
	}
	cur.Ver = max(time.Now().UnixMicro(), cur.Ver+1)
	args, err := instrumentArgs(cur, cur.Ver)
	if err != nil {
		return err
	}
	if _, err := q.db.Exec(ctx, `WITH v AS (INSERT INTO instrument_ver (`+instrumentColumns+`, is_deleted)
VALUES (`+instrumentParams+`, true) RETURNING sid)
DELETE FROM instrument WHERE sid = (SELECT sid FROM v)`, args...); err != nil {
		return err
	}
	state.forget(sid)
	return nil
}

func (b *pgBackend) WriteAliases(ctx context.Context, q *Queries, state *Catalog, aliases []*SymbolAlias, del bool) error {
	for _, a := range aliases {
		var err error
		if del {
			_, err = q.db.Exec(ctx, `DELETE FROM symbol_alias WHERE source = $1 AND raw_id = $2 AND start_ms = $3`, a.Source, a.RawID, a.StartMs)
		} else {
			_, err = q.db.Exec(ctx, `INSERT INTO symbol_alias (source, raw_id, start_ms, sid, end_ms)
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

func (b *pgBackend) ReservationLease(ctx context.Context, q *Queries, allocator *SIDAllocator) (func() error, error) {
	return acquireLocalSIDReservationLease(q.recoverySync(), ctx, allocator, false)
}

func (b *pgBackend) WriteRuleVersion(ctx context.Context, q *Queries, ins *Instrument) error {
	args, err := instrumentArgs(ins, ins.Ver)
	if err != nil {
		return err
	}
	_, err = q.db.Exec(ctx, pgInsertRuleVersionSQL, args...)
	return err
}

func (b *pgBackend) AwaitRuleVersions(context.Context, *Queries, []*Instrument) error { return nil }

// AddInstruments: the SIDs come from the sequence-backed instrument table.
func (b *pgBackend) AddInstruments(ctx context.Context, q *Queries, state *Catalog, arg []*Instrument) (int64, error) {
	if len(arg) == 0 {
		return 0, nil
	}
	allocator := state.sidAllocator()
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
