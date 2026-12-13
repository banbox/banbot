package orm

import (
	"context"
	"errors"
	"strconv"
	"time"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
	"github.com/jackc/pgx/v5"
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
