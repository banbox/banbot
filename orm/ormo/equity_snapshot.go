package ormo

import (
	"context"
	"database/sql"
	"math"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// Equity snapshot retention: full resolution for EquityFullResMS, then one row
// per hour up to EquityMaxAgeMS, then deleted.
const (
	EquityFullResMS = int64(14 * 24 * 3600 * 1000)
	EquityMaxAgeMS  = int64(2 * 365 * 24 * 3600 * 1000)
	equityHourMS    = int64(3600 * 1000)
)

// EquitySnapshot is one point of the live equity curve of a bot task.
// BotEquity is BotPnL anchored to the base capital fixed at the first record,
// so BotEquity-BotPnL is the same base on every row of a task.
// AccountEquity is nil when the environment has no exchange equity or the
// value could not be read.
type EquitySnapshot struct {
	TaskID        int64
	TsMS          int64
	BotPnL        float64
	BotEquity     float64
	AccountEquity *float64
	Currency      string
	OpenOrders    int
}

const ensureEquitySnapshotSQL = `CREATE TABLE IF NOT EXISTS equity_snapshot (
	task_id        INTEGER NOT NULL,
	ts_ms          INTEGER NOT NULL,
	bot_pnl        REAL    NOT NULL,
	bot_equity     REAL    NOT NULL,
	account_equity REAL,
	currency       TEXT    NOT NULL DEFAULT '',
	open_orders    INTEGER NOT NULL DEFAULT 0,
	PRIMARY KEY (task_id, ts_ms)
) WITHOUT ROWID`

// EnsureEquitySnapshotTable creates the table on a writable connection. It is
// idempotent, which is also how databases created before the table existed are
// upgraded.
func EnsureEquitySnapshotTable(ctx context.Context, db DBTX) *errs.Error {
	if _, err := db.ExecContext(ctx, ensureEquitySnapshotSQL); err != nil {
		return errs.New(core.ErrDbExecFail, err)
	}
	return nil
}

func isMissingTable(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no such table")
}

// SaveEquitySnapshot inserts a snapshot; a row with the same (task_id, ts_ms)
// is replaced so a retry never duplicates.
func SaveEquitySnapshot(state *OrderState, snap *EquitySnapshot) *errs.Error {
	_, conn, err := state.Conn(true)
	if err != nil {
		return err
	}
	defer conn.Close()
	ctx := context.Background()
	if err := EnsureEquitySnapshotTable(ctx, conn); err != nil {
		return err
	}
	return InsertEquitySnapshot(ctx, conn, snap)
}

// InsertEquitySnapshot writes one row; the table must exist.
func InsertEquitySnapshot(ctx context.Context, db DBTX, snap *EquitySnapshot) *errs.Error {
	var acc any
	if snap.AccountEquity != nil {
		acc = *snap.AccountEquity
	}
	_, err := db.ExecContext(ctx, `insert into equity_snapshot
		(task_id, ts_ms, bot_pnl, bot_equity, account_equity, currency, open_orders)
		values (?, ?, ?, ?, ?, ?, ?)
		on conflict(task_id, ts_ms) do update set
			bot_pnl=excluded.bot_pnl, bot_equity=excluded.bot_equity,
			account_equity=excluded.account_equity, currency=excluded.currency,
			open_orders=excluded.open_orders`,
		snap.TaskID, snap.TsMS, snap.BotPnL, snap.BotEquity, acc, snap.Currency, snap.OpenOrders)
	if err != nil {
		return errs.New(core.ErrDbExecFail, err)
	}
	return nil
}

// LoadEquityBase returns the base capital of a task (BotEquity-BotPnL of its
// latest row). ok is false when the task has no rows yet.
func LoadEquityBase(ctx context.Context, db DBTX, taskID int64) (base float64, currency string, ok bool, err *errs.Error) {
	row := db.QueryRowContext(ctx, `select bot_equity-bot_pnl, currency from equity_snapshot
		where task_id=? order by ts_ms desc limit 1`, taskID)
	if e := row.Scan(&base, &currency); e != nil {
		if e == sql.ErrNoRows || isMissingTable(e) {
			return 0, "", false, nil
		}
		return 0, "", false, errs.New(core.ErrDbReadFail, e)
	}
	return base, currency, true, nil
}

// ListEquitySnapshots returns rows of a task with startMS<=ts<=stopMS ordered
// by time. Zero or negative bounds mean unbounded. A database without the
// table yields no rows.
func ListEquitySnapshots(ctx context.Context, db DBTX, taskID, startMS, stopMS int64) ([]*EquitySnapshot, *errs.Error) {
	query := `select task_id, ts_ms, bot_pnl, bot_equity, account_equity, currency, open_orders
		from equity_snapshot where task_id=?`
	args := []any{taskID}
	if startMS > 0 {
		query += " and ts_ms>=?"
		args = append(args, startMS)
	}
	if stopMS > 0 {
		query += " and ts_ms<=?"
		args = append(args, stopMS)
	}
	query += " order by ts_ms"
	rows, e := db.QueryContext(ctx, query, args...)
	if e != nil {
		if isMissingTable(e) {
			return nil, nil
		}
		return nil, errs.New(core.ErrDbReadFail, e)
	}
	defer rows.Close()
	var res []*EquitySnapshot
	for rows.Next() {
		s := &EquitySnapshot{}
		var acc sql.NullFloat64
		if e := rows.Scan(&s.TaskID, &s.TsMS, &s.BotPnL, &s.BotEquity, &acc, &s.Currency, &s.OpenOrders); e != nil {
			return nil, errs.New(core.ErrDbReadFail, e)
		}
		if acc.Valid && !math.IsNaN(acc.Float64) && !math.IsInf(acc.Float64, 0) {
			v := acc.Float64
			s.AccountEquity = &v
		}
		res = append(res, s)
	}
	if e := rows.Err(); e != nil {
		return nil, errs.New(core.ErrDbReadFail, e)
	}
	return res, nil
}

// ClosedProfitSum is the summed Profit of the finished orders of a task.
func ClosedProfitSum(ctx context.Context, db DBTX, taskID int64) (float64, *errs.Error) {
	var sum float64
	e := db.QueryRowContext(ctx, `select coalesce(sum(profit), 0) from iorder where task_id=? and status=?`,
		taskID, InOutStatusFullExit).Scan(&sum)
	if e != nil {
		return 0, errs.New(core.ErrDbReadFail, e)
	}
	return sum, nil
}

// PruneEquitySnapshots applies the retention policy of one task: rows older
// than EquityMaxAgeMS are deleted, rows older than EquityFullResMS keep only the
// first row of each hour. It returns the number of deleted rows and is
// idempotent.
func PruneEquitySnapshots(ctx context.Context, db DBTX, taskID, nowMS int64) (int64, *errs.Error) {
	var total int64
	res, e := db.ExecContext(ctx, `delete from equity_snapshot where task_id=? and ts_ms<?`, taskID, nowMS-EquityMaxAgeMS)
	if e != nil {
		return 0, errs.New(core.ErrDbExecFail, e)
	}
	if n, _ := res.RowsAffected(); n > 0 {
		total += n
	}
	cut := nowMS - EquityFullResMS
	res, e = db.ExecContext(ctx, `delete from equity_snapshot where task_id=? and ts_ms<?
		and ts_ms not in (select min(ts_ms) from equity_snapshot where task_id=? and ts_ms<? group by ts_ms/?)`,
		taskID, cut, taskID, cut, equityHourMS)
	if e != nil {
		return total, errs.New(core.ErrDbExecFail, e)
	}
	if n, _ := res.RowsAffected(); n > 0 {
		total += n
	}
	return total, nil
}

// PruneEquitySnapshotsFor opens a writable connection and prunes one task.
func PruneEquitySnapshotsFor(state *OrderState, taskID, nowMS int64) (int64, *errs.Error) {
	_, conn, err := state.Conn(true)
	if err != nil {
		return 0, err
	}
	defer conn.Close()
	ctx := context.Background()
	if err := EnsureEquitySnapshotTable(ctx, conn); err != nil {
		return 0, err
	}
	return PruneEquitySnapshots(ctx, conn, taskID, nowMS)
}
