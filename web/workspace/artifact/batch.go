package artifact

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banbot/web/workspace/report"
)

// Receipt names the tasks queued by one batch.
type Receipt struct {
	BatchID string  `json:"batch_id"`
	TaskIDs []int64 `json:"task_ids"`
}

// Loaded is one effective backtest configuration resolved from YAML files.
type Loaded struct {
	Raw []byte
	Cfg *config.Config
	// Args builds the command line of the run for the task output path ($backtest/<dir>).
	Args func(btPath string, separate bool) string
}

// Ticket is the idempotency journal entry of one submission: it reserves the key inside the task
// transaction, returns the first task of a replay and records the result on commit.
type Ticket interface {
	Begin(ctx context.Context, db *sql.DB) (*sql.Tx, error)
	Lookup(ctx context.Context, tx *sql.Tx) (*ormu.Task, error)
	Finish(ctx context.Context, tx *sql.Tx, taskID int64) error
}

// Deps is what a Store needs from the hosting server.
type Deps struct {
	// Conn opens the task database.
	Conn func() (*ormu.Queries, *sqlitex.TrackedDB, error)
	// BacktestDir is the report output root.
	BacktestDir func() string
	// TaskDir resolves a task's report directory below BacktestDir.
	TaskDir func(*ormu.Task) (string, error)
	// ReportDirs lists the report directories of a task, the first being its summary.
	ReportDirs func(*ormu.Task) ([]string, error)
	// Prepare snapshots inline configs into a private temp dir and returns the resolved file paths.
	Prepare func(configs map[string]string, paths []string) (dir string, files []string, err error)
	// Load validates and resolves configuration files into an effective run.
	Load func(files []string) (Loaded, error)
	// NewTicket opens the idempotency journal entry of a submission.
	NewTicket func(mode, key string, input any) (Ticket, error)
	// Overlay puts the workspace configuration below the inline configs of a client (nil: none). databaseOnly
	// takes only the database section, for a re-run of a stored configuration.
	Overlay func(configs map[string]string, paths []string, databaseOnly bool) (map[string]string, []string, error)
	// Hold keeps the credentials of a committed run that its stored configuration lacks.
	Hold func(id int64, full, stored []byte)
	// Notify wakes the scheduler for a committed task.
	Notify func(*ormu.Task)
}

// Store submits and reads backtest artifacts.
type Store struct{ Deps }

type item struct {
	Loaded
	separate bool
	batch    report.BatchInfo
}

// ReadBatch returns the tasks of a batch.
func (s *Store) ReadBatch(ctx context.Context, batchID string) (Receipt, error) {
	if strings.TrimSpace(batchID) == "" || len(batchID) > 128 {
		return Receipt{}, fail(Invalid, "batch_id", "expected a batch ID of at most 128 bytes")
	}
	_, conn, err := s.Conn()
	if err != nil {
		return Receipt{}, err
	}
	defer conn.Close()
	return readBatch(ctx, conn, batchID)
}

type queryer interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
}

func readBatch(ctx context.Context, q queryer, batchID string) (Receipt, error) {
	receipt := Receipt{BatchID: batchID}
	rows, err := q.QueryContext(ctx, `SELECT id FROM task WHERE mode='backtest'
		AND CASE WHEN json_valid(info) THEN json_extract(info, '$.batchId') END = ? ORDER BY id LIMIT ?`, batchID, report.GridLimit)
	if err != nil {
		return receipt, err
	}
	defer rows.Close()
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			return receipt, err
		}
		receipt.TaskIDs = append(receipt.TaskIDs, id)
	}
	if err := rows.Err(); err != nil {
		return receipt, err
	}
	if len(receipt.TaskIDs) == 0 {
		return receipt, fail(NotFound, "batch_id", "backtest batch was not found")
	}
	return receipt, nil
}

// SubmitBatch queues every run, or for mode backtest_grid every grid combination of the single run, in
// one transaction. A replay of the same key and arguments returns the original receipt.
func (s *Store) SubmitBatch(ctx context.Context, mode, key string, runs []Run, grid map[string][]float64) (Receipt, error) {
	var receipt Receipt
	if err := ValidateRuns(runs); err != nil {
		return receipt, err
	}
	var combinations []map[string]float64
	if mode == "backtest_grid" {
		for name := range grid {
			if len(name) > maxNameBytes {
				return receipt, fail(Invalid, "grid", "parameter names may contain at most 256 bytes")
			}
		}
		var err error
		if combinations, err = report.ExpandGrid(grid); err != nil {
			return receipt, fail(Invalid, "grid", "expected distinct finite values and 1 to 64 combinations")
		}
	}
	ticket, err := s.NewTicket(mode, key, struct {
		Runs []Run
		Grid map[string][]float64
	}{runs, grid})
	if err != nil {
		return receipt, err
	}
	_, conn, err := s.Conn()
	if err != nil {
		return receipt, err
	}
	defer conn.Close()
	tx, err := ticket.Begin(ctx, conn.DB)
	if err != nil {
		return receipt, err
	}
	defer tx.Rollback()
	previous, err := ticket.Lookup(ctx, tx)
	if err != nil {
		return receipt, err
	}
	if previous != nil {
		var batch report.BatchInfo
		if json.Unmarshal([]byte(previous.Info), &batch) != nil || batch.BatchID == "" {
			return receipt, fail(Internal, "batch_id", "stored batch receipt is invalid")
		}
		receipt, err = readBatch(ctx, tx, batch.BatchID)
		if err == nil && len(receipt.TaskIDs) != batch.BatchSize {
			err = fail(NotFound, "batch_id", "one or more tasks from the original batch were removed")
		}
		return receipt, err
	}
	batchID := rand.Text()
	var items []item
	for _, run := range runs {
		prepared, err := s.prepareRun(ctx, run, combinations, false)
		if err != nil {
			return receipt, err
		}
		items = append(items, prepared...)
	}
	for i := range items {
		items[i].batch.BatchID = batchID
		items[i].batch.BatchSize = len(items)
	}
	tasks, err := s.commit(ctx, tx, ticket, items)
	if err != nil {
		return receipt, err
	}
	receipt.BatchID = batchID
	for _, task := range tasks {
		receipt.TaskIDs = append(receipt.TaskIDs, task.ID)
	}
	return receipt, nil
}

// Rerun queues a new backtest from the saved configuration of task id. A replay of the same key returns
// the first task.
func (s *Store) Rerun(ctx context.Context, key string, id int64) (*ormu.Task, error) {
	if id <= 0 {
		return nil, fail(Invalid, "task_id", "expected a positive task ID")
	}
	ticket, err := s.NewTicket("backtest_rerun", key, id)
	if err != nil {
		return nil, err
	}
	_, conn, err := s.Conn()
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	tx, err := ticket.Begin(ctx, conn.DB)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	previous, err := ticket.Lookup(ctx, tx)
	if err != nil {
		return nil, err
	}
	if previous != nil {
		return previous, nil
	}
	task, err := ormu.New(tx).GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || err == nil && task.Mode != "backtest" {
		return nil, fail(NotFound, "task_id", "backtest task was not found")
	}
	if err != nil {
		return nil, err
	}
	raw, err := s.ReadConfig(task)
	if err != nil {
		return nil, err
	}
	items, err := s.prepareRun(ctx, Run{
		Configs: map[string]string{"@config.yml": string(raw)}, Paths: []string{"@config.yml"}, Separate: report.Separate(task),
	}, nil, true)
	if err != nil {
		return nil, err
	}
	tasks, err := s.commit(ctx, tx, ticket, items)
	if err != nil {
		return nil, err
	}
	return tasks[0], nil
}

func (s *Store) prepareRun(ctx context.Context, run Run, combinations []map[string]float64, databaseOnly bool) ([]item, error) {
	if s.Overlay != nil {
		var err error
		if run.Configs, run.Paths, err = s.Overlay(run.Configs, run.Paths, databaseOnly); err != nil {
			return nil, fail(Invalid, "configs", err.Error())
		}
	}
	tempDir, files, err := s.Prepare(run.Configs, run.Paths)
	if err != nil {
		return nil, fail(Invalid, "configs", "could not prepare inline configuration files")
	}
	defer os.RemoveAll(tempDir)
	base, err := s.Load(files)
	if err != nil {
		return nil, fail(Invalid, "configs", "backtest configuration failed validation")
	}
	if len(base.Raw) > ConfigLimit {
		return nil, fail(Invalid, "configs", "effective configuration exceeds the size limit")
	}
	if combinations == nil {
		return []item{{Loaded: base, separate: run.Separate}}, nil
	}
	overrideDir, err := os.MkdirTemp(tempDir, "grid-")
	if err != nil {
		return nil, err
	}
	override := filepath.Join(overrideDir, "config.yml")
	items := make([]item, 0, len(combinations))
	for _, values := range combinations {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		candidate, err := report.GridYAML(base.Raw, values)
		if err != nil {
			return nil, fail(Invalid, "grid", "grid dimensions must name distinct time-series policy parameters")
		}
		if err := os.WriteFile(override, candidate, 0600); err != nil {
			return nil, err
		}
		loaded, err := s.Load([]string{override})
		if err != nil || len(loaded.Raw) > ConfigLimit {
			return nil, fail(Invalid, "grid", "a grid candidate failed backtest configuration validation")
		}
		items = append(items, item{Loaded: loaded, separate: run.Separate, batch: report.BatchInfo{BatchParams: values}})
	}
	return items, nil
}

// commit writes the output directories, inserts every task row and records the receipt in one transaction,
// and only then wakes the scheduler.
func (s *Store) commit(ctx context.Context, tx *sql.Tx, ticket Ticket, items []item) ([]*ormu.Task, error) {
	queries := ormu.New(tx)
	dirs := make([]string, 0, len(items))
	committed := false
	defer func() {
		if !committed {
			for _, dir := range dirs {
				_ = os.RemoveAll(dir)
			}
		}
	}()
	tasks := make([]*ormu.Task, 0, len(items))
	kept := make([][]byte, 0, len(items))
	for _, it := range items {
		dir, err := config.AllocateOutputDir(filepath.Join(s.BacktestDir(), textx.MD5(it.Raw)[:10]))
		if err != nil {
			return nil, err
		}
		dirs = append(dirs, dir)
		path := filepath.Base(dir)
		stored, _, err := config.SnapshotText(it.Raw)
		if err != nil {
			return nil, err
		}
		if err := config.WriteConfigAtomic(filepath.Join(dir, "config.yml"), nil, stored); err != nil {
			return nil, err
		}
		params := ormu.AddTaskParams{
			Mode: "backtest", Path: path, Args: it.Args("$backtest/"+path, it.separate),
			Config: string(stored), Strats: strings.Join(it.Cfg.Strats(), ","),
			Periods: strings.Join(it.Cfg.RunTimeFrames(), ","), Pairs: it.Cfg.ShowPairs(),
			CreateAt: btime.UTCStamp(), Status: ormu.BtStatusInit,
		}
		if it.Cfg.TimeRange != nil {
			params.StartAt, params.StopAt = it.Cfg.TimeRange.StartMS, it.Cfg.TimeRange.EndMS
		}
		if it.batch.BatchID != "" {
			info, err := json.Marshal(it.batch)
			if err != nil {
				return nil, err
			}
			params.Info = string(info)
		}
		task, err := queries.AddTask(ctx, params)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
		kept = append(kept, stored)
	}
	if err := ticket.Finish(ctx, tx, tasks[0].ID); err != nil {
		return nil, err
	}
	committed = true
	for i, task := range tasks {
		if s.Hold != nil {
			s.Hold(task.ID, items[i].Raw, kept[i])
		}
		s.Notify(task)
	}
	return tasks, nil
}
