package sched

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/pkg/fsx"
	"github.com/banbox/banbot/pkg/textx"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

// BacktestRequest is one editor-submitted backtest: inline config files plus the run options.
type BacktestRequest struct {
	Separate bool
	Configs  map[string]string
	Paths    []string
	DupMode  string // "backup" archives the previous report directory of the same configuration
}

// Rerun is one backtest of a batch submission: a loaded config, its effective YAML and the
// metadata stored with the row.
type Rerun struct {
	Spec     *config.Spec
	Cfg      *config.Config
	Raw      []byte
	Separate bool
	Original string // args of the task being rerun; its flags carry over
	Batch    report.BatchInfo
}

func addParams(cfg *config.Config, path, args string, raw []byte) ormu.AddTaskParams {
	p := ormu.AddTaskParams{Mode: tasks.ModeBacktest, Path: path, Args: args, Config: string(raw),
		Strats: strings.Join(cfg.Strats(), ","), Periods: strings.Join(cfg.RunTimeFrames(), ","),
		Pairs: cfg.ShowPairs(), CreateAt: btime.UTCStamp(), Status: ormu.BtStatusInit}
	if cfg.TimeRange != nil {
		p.StartAt, p.StopAt = cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	}
	return p
}

// SubmitBacktest stores a backtest of inline configuration and queues it. The request-owned
// config files are snapshotted before parsing so a concurrent request cannot change them between
// hash and load. With sub, a repeated key returns the first task. Without sub a shutdown while
// queueing is reported as context.Canceled.
func (s *Scheduler) SubmitBacktest(ctx context.Context, req BacktestRequest, sub *tasks.Submission) (*ormu.Task, error) {
	qu, conn, openErr := s.deps.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	var tx *sql.Tx
	if sub != nil {
		var err error
		if tx, err = sub.Begin(ctx, conn.DB); err != nil {
			return nil, err
		}
		defer tx.Rollback()
		previous, err := sub.Lookup(ctx, tx)
		if err != nil || previous != nil {
			return previous, err
		}
		qu = qu.WithTx(tx)
	}
	configTempDir, paths, err := s.deps.PrepareConfigs(req.Configs, req.Paths)
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(configTempDir)
	spec, cfg, cfgData, err := s.deps.LoadSpec(paths)
	if err != nil {
		return nil, err
	}
	hashVal := textx.MD5(cfgData)[:10]
	backtestRoot := s.deps.BacktestDir()
	basePath := filepath.Join(backtestRoot, hashVal)
	// Mkdir is the allocation operation, so concurrent submissions of the same configuration
	// receive hash, hash_1, hash_2, ... without sharing report files.
	absPath, err := config.AllocateOutputDir(basePath)
	if err != nil {
		return nil, err
	}
	keepOutput, backupAbs, backupOwned := false, "", false
	defer func() {
		if !keepOutput {
			_ = os.RemoveAll(absPath)
		}
		if backupAbs != "" && !backupOwned {
			_ = os.RemoveAll(backupAbs)
		}
	}()
	relPath, err := filepath.Rel(backtestRoot, absPath)
	if err != nil {
		return nil, err
	}
	taskPath := filepath.ToSlash(relPath)
	btPath := "$backtest/" + taskPath

	// "backup" archives the original hash directory under a unique path; the new run always
	// writes to its reserved directory, so it can never truncate another task's reports.
	if fsx.Exists(filepath.Join(basePath, "config.yml")) && req.DupMode == "backup" {
		if backupAbs, backupOwned, err = backupReport(ctx, qu, backtestRoot, basePath, hashVal); err != nil {
			return nil, err
		}
	}
	stored, _, err := config.SnapshotText(cfgData)
	if err != nil {
		return nil, err
	}
	if err := config.WriteConfigAtomic(filepath.Join(absPath, "config.yml"), nil, stored); err != nil {
		return nil, err
	}
	task, err := qu.AddTask(ctx, addParams(cfg, taskPath, report.BacktestArgs(spec, btPath, req.Separate), stored))
	if err != nil {
		return nil, err
	}
	if tx != nil {
		if err := sub.Finish(ctx, tx, task.ID); err != nil {
			return nil, err
		}
	}
	s.logger().Info("add backtest", zap.Int64("id", task.ID), zap.String("path", taskPath))
	// A backup without an old database row has no owner until this task is accepted.
	backupOwned = backupOwned || backupAbs != ""
	keepOutput = true
	s.holdSecrets(task.ID, cfgData, stored)
	if !s.Enqueue(task) && sub == nil {
		return nil, context.Canceled
	}
	return task, nil
}

// backupReport copies the report directory basePath to a fresh <hash>_<oldID> sibling and points the
// previous task row at the copy. owned reports whether a row owns the backup, so a later failure
// must keep it; otherwise the caller removes the returned directory on failure.
func backupReport(ctx context.Context, qu *ormu.Queries, root, basePath, hash string) (abs string, owned bool, err error) {
	oldTasks, findErr := qu.FindTasks(ctx, ormu.FindTasksParams{Mode: tasks.ModeBacktest, Path: hash})
	if findErr != nil {
		return "", false, findErr
	}
	var old *ormu.Task
	name := hash + "_bak"
	if len(oldTasks) > 0 {
		old = oldTasks[0]
		// a queued or running task still writes to basePath (its Args): repointing its row at a copy loses the result
		if old.Status == ormu.BtStatusInit || old.Status == ormu.BtStatusRunning {
			return "", false, nil
		}
		name = hash + "_" + strconv.FormatInt(old.ID, 10)
	}
	if abs, err = config.AllocateOutputDir(filepath.Join(root, name)); err != nil {
		return "", false, err
	}
	rel, err := filepath.Rel(root, abs)
	if err == nil {
		err = fsx.CopyDir(basePath, abs)
	}
	if err != nil {
		_ = os.RemoveAll(abs)
		return "", false, err
	}
	if old == nil {
		return abs, false, nil
	}
	if err = qu.SetTaskPath(ctx, ormu.SetTaskPathParams{ID: old.ID, Path: filepath.ToSlash(rel)}); err != nil {
		return abs, false, err
	}
	// Once the old row points at the copy it owns the backup, even if registering the new task fails.
	return abs, true, nil
}

// SubmitReruns stores several backtests in one transaction and queues them; the report
// directories are removed again when the transaction fails.
func (s *Scheduler) SubmitReruns(ctx context.Context, items []Rerun) ([]*ormu.Task, error) {
	qu, conn, connErr := s.deps.Conn()
	if connErr != nil {
		return nil, connErr
	}
	defer conn.Close()
	params := make([]ormu.AddTaskParams, 0, len(items))
	stored := make([][]byte, len(items))
	var reserved []string
	committed := false
	defer func() {
		if !committed {
			for _, path := range reserved {
				_ = os.RemoveAll(path)
			}
		}
	}()
	for i, item := range items {
		absPath, err := config.AllocateOutputDir(filepath.Join(s.deps.BacktestDir(), textx.MD5(item.Raw)[:10]))
		if err != nil {
			return nil, err
		}
		reserved = append(reserved, absPath)
		path := filepath.Base(absPath)
		btPath := "$backtest/" + path
		args, err := tasks.RerunArgs(item.Original, btPath, report.BacktestArgs(item.Spec, btPath, item.Separate))
		if err != nil {
			return nil, err
		}
		if stored[i], _, err = config.SnapshotText(item.Raw); err != nil {
			return nil, err
		}
		if err := config.WriteConfigAtomic(filepath.Join(absPath, "config.yml"), nil, stored[i]); err != nil {
			return nil, err
		}
		p := addParams(item.Cfg, path, args, stored[i])
		if item.Batch.BatchID != "" {
			info, err := json.Marshal(item.Batch)
			if err != nil {
				return nil, err
			}
			p.Info = string(info)
		}
		params = append(params, p)
	}
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	added := make([]*ormu.Task, 0, len(params))
	txQueries := qu.WithTx(tx)
	for _, p := range params {
		task, err := txQueries.AddTask(ctx, p)
		if err != nil {
			return nil, err
		}
		added = append(added, task)
	}
	if err := tx.Commit(); err != nil {
		return nil, err
	}
	committed = true
	for i, task := range added {
		s.holdSecrets(task.ID, items[i].Raw, stored[i])
		if !s.Enqueue(task) {
			break
		}
	}
	return added, nil
}
