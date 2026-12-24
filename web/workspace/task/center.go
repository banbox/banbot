package task

import (
	"context"
	"database/sql"
	"encoding/json"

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
	// NoData marks a finished backtest that processed no candle.
	NoData bool `json:"no_data,omitempty"`
	// Run is the time passed and replay position of a running task.
	Run *RunProgress `json:"run_progress,omitempty"`
}

// RunProgress is what the server knows about the passage of a run. Fields it does not know are omitted.
type RunProgress struct {
	ElapsedMS *int64 `json:"elapsed_ms,omitempty"`
	Basis     string `json:"progress_basis,omitempty"`
	// Phase is "preparing" or "replaying", for a running single-report time-series backtest.
	Phase     string   `json:"phase,omitempty"`
	ReplayPct *float64 `json:"replay_pct,omitempty"` // share of the simulated period replayed (estimate)
	// SimulatedDate is the approximate simulated day being replayed, derived from ReplayPct (estimate).
	SimulatedDate string `json:"simulated_date,omitempty"`
}

// RowOf summarizes a stored task for the task center.
func RowOf(task *ormu.Task) Row {
	stage, _ := Lifecycle(task.Status)
	return Row{NoData: noData(task), ID: task.ID, Mode: task.Mode, Status: task.Status, Stage: stage, Progress: task.Progress, CreateAt: task.CreateAt,
		StartAt: task.StartAt, StopAt: task.StopAt, Strats: SafeText(task.Strats), Periods: SafeText(task.Periods), Pairs: SafeText(task.Pairs)}
}

// noData reports a finished backtest that processed no candle (the SQL of ListCenter applies the same rule).
func noData(task *ormu.Task) bool {
	var info struct {
		BarNum *float64 `json:"barNum"`
	}
	return task.Mode == ModeBacktest && task.Status == ormu.BtStatusDone &&
		json.Unmarshal([]byte(task.Info), &info) == nil && info.BarNum != nil && *info.BarNum == 0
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
		SELECT id, mode, status, progress, create_at, start_at, stop_at, strats, periods, pairs,
			COALESCE(CASE WHEN mode = 'backtest' AND status = 3 AND json_valid(info) THEN json_extract(info, '$.barNum') = 0 END, 0)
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
			&row.Strats, &row.Periods, &row.Pairs, &row.NoData); err != nil {
			return nil, err
		}
		row.Strats, row.Periods, row.Pairs = SafeText(row.Strats), SafeText(row.Periods), SafeText(row.Pairs)
		row.Stage, _ = Lifecycle(row.Status)
		list = append(list, row)
	}
	return list, rows.Err()
}

// ListArgs filters the task center list.
type ListArgs struct {
	Mode   string `json:"mode,omitempty" query:"mode" jsonschema:"Filter by data_download, data_import, data_export, build, backtest, optimize or script_run"`
	Status int64  `json:"status,omitempty" query:"status" jsonschema:"Task status code, or zero for all statuses"`
}

// Problem names the first invalid filter field and why; field is empty when the filter is valid.
func (a ListArgs) Problem(knownMode func(string) bool) (field, reason string) {
	switch {
	case a.Mode != "" && !knownMode(a.Mode):
		return "mode", "unknown task center mode"
	case a.Status < 0 || a.Status > StatusInterrupted:
		return "status", "unknown task status"
	}
	return "", ""
}

// StatusOut is the compact status of one task.
type StatusOut struct {
	ID        int64   `json:"id"`
	Mode      string  `json:"mode"`
	Status    int64   `json:"status"`
	Stage     string  `json:"stage"`
	Progress  float64 `json:"progress"`
	CreatedMS int64   `json:"created_at_ms"`
}

// RefTaskID names the task for the tool result's source.
func (t StatusOut) RefTaskID() int64 { return t.ID }

// StatusOf is the compact status of a task row.
func StatusOf(task *ormu.Task) StatusOut {
	stage, _ := Lifecycle(task.Status)
	return StatusOut{ID: task.ID, Mode: task.Mode, Status: task.Status, Stage: stage, Progress: task.Progress, CreatedMS: task.CreateAt}
}
