package ormo

import (
	"context"
	"database/sql"
	"encoding/json"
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
	// OpenAttr splits the open profit inside BotPnL by strategy and by market. nil: the row carries no split (a
	// row written before the split existed, or one read from a database without the column).
	OpenAttr *OpenAttr
}

// OpenAttr is the Profit of the open orders of one snapshot, summed per strategy and per market (the unit of
// BotPnL). Only the groups that have open orders appear, so a flat account stores the empty object "{}" (the split is known and empty); NULL marks a row without a split. Each map sums to the
// open part of BotPnL. Stored as the JSON text {"s":{strategy:profit},"m":{market:profit}} (keys sorted).
type OpenAttr struct {
	Strategies map[string]float64 `json:"s,omitempty"`
	Markets    map[string]float64 `json:"m,omitempty"`
}

func (a *OpenAttr) encode() any {
	if a == nil {
		return nil
	}
	buf, err := json.Marshal(a)
	if err != nil { // NaN / Inf profits: nothing is recorded rather than a wrong split
		return nil
	}
	return string(buf)
}

func decodeOpenAttr(raw sql.NullString) *OpenAttr {
	if !raw.Valid || raw.String == "" {
		return nil
	}
	a := &OpenAttr{}
	if json.Unmarshal([]byte(raw.String), a) != nil {
		return nil
	}
	return a
}

const ensureEquitySnapshotSQL = `CREATE TABLE IF NOT EXISTS equity_snapshot (
	task_id        INTEGER NOT NULL,
	ts_ms          INTEGER NOT NULL,
	bot_pnl        REAL    NOT NULL,
	bot_equity     REAL    NOT NULL,
	account_equity REAL,
	currency       TEXT    NOT NULL DEFAULT '',
	open_orders    INTEGER NOT NULL DEFAULT 0,
	open_attr      TEXT,
	PRIMARY KEY (task_id, ts_ms)
) WITHOUT ROWID`

// EnsureEquitySnapshotTable creates the table on a writable connection and adds the open_attr column to a table
// created before it existed. It is idempotent, which is also how databases created before the table existed are
// upgraded.
func EnsureEquitySnapshotTable(ctx context.Context, db DBTX) *errs.Error {
	if _, err := db.ExecContext(ctx, ensureEquitySnapshotSQL); err != nil {
		return errs.New(core.ErrDbExecFail, err)
	}
	var has int
	if e := db.QueryRowContext(ctx, `select count(*) from pragma_table_info('equity_snapshot') where name='open_attr'`).Scan(&has); e != nil {
		return errs.New(core.ErrDbReadFail, e)
	}
	if has == 0 {
		if _, e := db.ExecContext(ctx, `ALTER TABLE equity_snapshot ADD COLUMN open_attr TEXT`); e != nil &&
			!strings.Contains(e.Error(), "duplicate column") {
			return errs.New(core.ErrDbExecFail, e)
		}
	}
	return nil
}

func isMissingTable(err error) bool {
	return err != nil && strings.Contains(err.Error(), "no such table")
}

// SaveEquitySnapshot inserts a snapshot; a row with the same (task_id, ts_ms)
// is replaced so a retry never duplicates.
func SaveEquitySnapshot(ctx context.Context, state *OrderState, snap *EquitySnapshot) *errs.Error {
	_, conn, err := state.Conn(ctx, true)
	if err != nil {
		return err
	}
	defer conn.Close()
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
		(task_id, ts_ms, bot_pnl, bot_equity, account_equity, currency, open_orders, open_attr)
		values (?, ?, ?, ?, ?, ?, ?, ?)
		on conflict(task_id, ts_ms) do update set
			bot_pnl=excluded.bot_pnl, bot_equity=excluded.bot_equity,
			account_equity=excluded.account_equity, currency=excluded.currency,
			open_orders=excluded.open_orders, open_attr=excluded.open_attr`,
		snap.TaskID, snap.TsMS, snap.BotPnL, snap.BotEquity, acc, snap.Currency, snap.OpenOrders, snap.OpenAttr.encode())
	if err != nil {
		return errs.New(core.ErrDbExecFail, err)
	}
	return nil
}

// LoadEquityBase returns the base capital of a task (BotEquity-BotPnL of its
// latest row). ok is false when the task has no rows yet.
func LoadEquityBase(ctx context.Context, db DBTX, taskID int64) (base float64, currency string, ok bool, err *errs.Error) {
	return LoadEquityBaseSince(ctx, db, taskID, 0)
}

// LoadEquityBaseSince is LoadEquityBase over the rows with ts_ms>=sinceMS only: a task that dry-run accounts shared
// (TaskOwner.SharedSince) must not anchor its curve on another account's row.
func LoadEquityBaseSince(ctx context.Context, db DBTX, taskID, sinceMS int64) (base float64, currency string, ok bool, err *errs.Error) {
	row := db.QueryRowContext(ctx, `select bot_equity-bot_pnl, currency from equity_snapshot
		where task_id=? and ts_ms>=? order by ts_ms desc limit 1`, taskID, sinceMS)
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
	args := []any{taskID}
	where := "where task_id=?"
	if startMS > 0 {
		where += " and ts_ms>=?"
		args = append(args, startMS)
	}
	if stopMS > 0 {
		where += " and ts_ms<=?"
		args = append(args, stopMS)
	}
	where += " order by ts_ms"
	const cols = `select task_id, ts_ms, bot_pnl, bot_equity, account_equity, currency, open_orders`
	withAttr := true
	rows, e := db.QueryContext(ctx, cols+`, open_attr from equity_snapshot `+where, args...)
	if e != nil && strings.Contains(e.Error(), "no such column") { // a database not yet upgraded by a writer
		withAttr = false
		rows, e = db.QueryContext(ctx, cols+` from equity_snapshot `+where, args...)
	}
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
		var attr sql.NullString
		dest := []any{&s.TaskID, &s.TsMS, &s.BotPnL, &s.BotEquity, &acc, &s.Currency, &s.OpenOrders}
		if withAttr {
			dest = append(dest, &attr)
		}
		if e := rows.Scan(dest...); e != nil {
			return nil, errs.New(core.ErrDbReadFail, e)
		}
		s.OpenAttr = decodeOpenAttr(attr)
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

// ClosedProfitSum is the summed Profit of the finished orders of a task's history (taskCondition).
func ClosedProfitSum(ctx context.Context, db DBTX, taskID int64) (float64, *errs.Error) {
	return ClosedProfitSumOf(ctx, db, taskID, "")
}

// ClosedProfitSumOf is ClosedProfitSum of one account of a shared task (GetOrdersArgs.Account); "" sums all.
func ClosedProfitSumOf(ctx context.Context, db DBTX, taskID int64, account string) (float64, *errs.Error) {
	var sum float64
	history, herr := New(db).historyOf(ctx, taskID)
	if herr != nil {
		return 0, herr
	}
	condition, args := history.condition([]any{InOutStatusFullExit})
	query := `select coalesce(sum(profit), 0) from iorder where status=$1 ` + condition
	if account != "" {
		query, args = query+accountCondition(len(args)+1), append(args, account)
	}
	e := db.QueryRowContext(ctx, query, args...).Scan(&sum)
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
