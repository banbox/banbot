package report

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/opt/repro"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/pkg/fsx"
	workspacetask "github.com/banbox/banbot/web/workspace/task"
)

// LogText is one page of log text. Next is the offset the page began at, zero when nothing precedes it.
type LogText struct {
	Data   string
	Status string
	Next   int64
}

// LogPage reads one page of a backtest log. A task without a log is Status "missing"; the
// placeholder text applies to unfiltered reads only.
func (s *Service) LogPage(ctx context.Context, taskID int64, q LogQuery) (LogText, error) {
	if q.EndMS > 0 && q.StartMS > q.EndMS {
		return LogText{}, &ArgError{Field: "start_ms", Message: "start_ms must not exceed end_ms"}
	}
	task, err := s.BacktestTask(ctx, taskID)
	if err != nil {
		return LogText{}, err
	}
	file, err := s.Layout().OpenLog(task, !q.Filtered(), workspacetask.FailureLog)
	if err != nil {
		return LogText{}, err
	}
	if file == nil {
		out := LogText{Status: "missing"}
		if !q.Filtered() {
			out.Data = "no logs"
		}
		return out, nil
	}
	defer file.Close()
	var location *time.Location
	if q.Filtered() {
		location = DisplayLocation(task.Config)
	}
	page, err := ReadLogPage(file, q, location)
	if err != nil {
		return LogText{}, fmt.Errorf("read backtest log: %w", err)
	}
	return LogText{Data: page.Data, Status: page.Status, Next: page.Start}, nil
}

// TailFile reads one page of a plain log file backwards from end (zero: the file end).
func TailFile(path string, limit, end int64) (LogText, error) {
	data, pos, err := fsx.ReadFileTail(path, limit, end)
	if err != nil {
		return LogText{}, err
	}
	return LogText{Data: string(data), Status: "ok", Next: pos}, nil
}

// SearchLog searches the log of a backtest task for a literal substring.
func (s *Service) SearchLog(task *ormu.Task, query string, before, limit int64) ([]string, int64, error) {
	file, err := s.Layout().OpenLog(task, true, workspacetask.FailureLog)
	if err != nil || file == nil {
		return []string{}, 0, err
	}
	defer file.Close()
	return SearchLog(file, query, before, limit)
}

// SignalPage reads one page of the recorded signals of a backtest.
func (s *Service) SignalPage(ctx context.Context, taskID int64, q SignalQuery) (SignalPage, error) {
	task, err := s.BacktestTask(ctx, taskID)
	if err != nil {
		return SignalPage{}, err
	}
	return s.Layout().Signals(ctx, task, q)
}

// OrderLifecycle reads the recorded events of one order of a backtest.
func (s *Service) OrderLifecycle(ctx context.Context, taskID int64, result int, orderID int64) ([]opt.BacktestLifecycleEvent, bool, error) {
	task, err := s.BacktestTask(ctx, taskID)
	if err != nil {
		return nil, false, err
	}
	return s.Layout().Lifecycle(ctx, task, result, orderID)
}

// FactorTimeline reads the factor decisions of a backtest from offset; line selects one for inspection.
func (s *Service) FactorTimeline(ctx context.Context, taskID int64, result, offset, line int) (FactorTimeline, error) {
	task, err := s.BacktestTask(ctx, taskID)
	if err != nil {
		return FactorTimeline{}, err
	}
	return s.Layout().FactorTimeline(ctx, task, result, offset, line)
}

// Determinism compares the reproducibility records of two backtests.
func (s *Service) Determinism(ctx context.Context, left, right int64) (repro.Comparison, error) {
	l, err := s.BacktestTask(ctx, left)
	if err != nil {
		return repro.Comparison{}, err
	}
	r, err := s.BacktestTask(ctx, right)
	if err != nil {
		return repro.Comparison{}, err
	}
	return s.Layout().Determinism(ctx, l, r)
}

// Snapshot reads the configuration snapshot of a backtest together with its task row.
func (s *Service) Snapshot(ctx context.Context, taskID int64, withConfig bool) (*ormu.Task, string, error) {
	task, err := s.BacktestTask(ctx, taskID)
	if err != nil || !withConfig {
		return task, "", err
	}
	snapshot, err := s.Layout().Snapshot(task)
	return task, snapshot, err
}

// Page cuts a timeline read at offset down to limit decisions and returns the offset of the next page,
// zero when the timeline ends.
func (t FactorTimeline) Page(offset, limit int) (FactorTimeline, int) {
	if limit > 0 && len(t.Decisions) > limit {
		t.Decisions, t.More = t.Decisions[:limit], true
	}
	if !t.More {
		return t, 0
	}
	return t, offset + len(t.Decisions)
}

// Querier runs a query against the task database.
type Querier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// BatchTaskIDs lists the backtest tasks of one grid batch.
func BatchTaskIDs(ctx context.Context, db Querier, batchID string) ([]int64, error) {
	rows, err := db.QueryContext(ctx, `SELECT id FROM task WHERE mode='backtest'
		AND CASE WHEN json_valid(info) THEN json_extract(info, '$.batchId') END = ? ORDER BY id LIMIT ?`, batchID, GridLimit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	ids := make([]int64, 0)
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

// SetNote stores the note of a task.
func SetNote(ctx context.Context, qu *ormu.Queries, id int64, note string) error {
	if err := qu.SetTaskNote(ctx, ormu.SetTaskNoteParams{ID: id, Note: note}); err != nil {
		return fmt.Errorf("update task note failed: %w", err)
	}
	return nil
}
