package task

import (
	"context"
	"database/sql"

	"github.com/banbox/banbot/orm/ormu"
)

// Row is one task of the task center list. Text columns are redacted.
type Row struct {
	ID       int64   `json:"id"`
	Mode     string  `json:"mode"`
	Status   int64   `json:"status"`
	Stage    string  `json:"stage"`
	Progress float64 `json:"progress"`
	CreateAt int64   `json:"createAt"`
	StartAt  int64   `json:"startAt,omitempty"`
	StopAt   int64   `json:"stopAt,omitempty"`
	Strats   string  `json:"strats,omitempty"`
	Periods  string  `json:"periods,omitempty"`
	Pairs    string  `json:"pairs,omitempty"`
}

// RowOf summarizes a stored task for the task center.
func RowOf(task *ormu.Task) Row {
	stage, _ := Lifecycle(task.Status)
	return Row{ID: task.ID, Mode: task.Mode, Status: task.Status, Stage: stage, Progress: task.Progress, CreateAt: task.CreateAt,
		StartAt: task.StartAt, StopAt: task.StopAt, Strats: SafeText(task.Strats), Periods: SafeText(task.Periods), Pairs: SafeText(task.Pairs)}
}

// ListQuery filters ListCenter: zero Mode, Status and Before select everything. Before is an
// exclusive upper task ID (the cursor of the previous page).
type ListQuery struct {
	Mode   string
	Status int64
	Before int64
	Limit  int
}

// ListCenter reads up to Limit task center rows, newest first.
func ListCenter(ctx context.Context, db *sql.DB, q ListQuery) ([]Row, error) {
	rows, err := db.QueryContext(ctx, `
		SELECT id, mode, status, progress, create_at, start_at, stop_at, strats, periods, pairs
		FROM task WHERE mode IN `+Modes+`
			AND (? = '' OR mode = ?) AND (? = 0 OR status = ?)
			AND (? = 0 OR id < ?) ORDER BY id DESC LIMIT ?`,
		q.Mode, q.Mode, q.Status, q.Status, q.Before, q.Before, q.Limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	list := make([]Row, 0, q.Limit)
	for rows.Next() {
		var row Row
		if err := rows.Scan(&row.ID, &row.Mode, &row.Status, &row.Progress, &row.CreateAt, &row.StartAt, &row.StopAt,
			&row.Strats, &row.Periods, &row.Pairs); err != nil {
			return nil, err
		}
		row.Strats, row.Periods, row.Pairs = SafeText(row.Strats), SafeText(row.Periods), SafeText(row.Pairs)
		row.Stage, _ = Lifecycle(row.Status)
		list = append(list, row)
	}
	return list, rows.Err()
}
