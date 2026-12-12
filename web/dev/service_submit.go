package dev

import (
	"context"
	"database/sql"
	"fmt"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/fsx"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/textx"
	"github.com/banbox/banbot/web/workspace/report"
	"go.uber.org/zap"
)

type runBacktestArgs struct {
	Separate bool              `json:"separate,omitempty"`
	Configs  map[string]string `json:"configs" validate:"required"`
	Paths    []string          `json:"paths,omitempty"`
	DupMode  string            `json:"dupMode,omitempty"`
}

func (s *DevServer) submitBacktest(ctx context.Context, args *runBacktestArgs, submission *mcpSubmission) (*ormu.Task, error) {
	qu, conn, openErr := s.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	var tx *sql.Tx
	if submission != nil {
		var err error
		tx, err = submission.begin(ctx, conn.DB)
		if err != nil {
			return nil, err
		}
		defer tx.Rollback()
		previous, err := submission.lookup(ctx, tx)
		if err != nil || previous != nil {
			return previous, err
		}
		qu = qu.WithTx(tx)
	}
	// Snapshot request-owned editor contents before parsing. In particular,
	// @config.yml must never be written to the shared data directory because a
	// concurrent request could otherwise change the file between hash and load.
	configTempDir, paths, err := runcfg.Prepare(s.parsePath, args.Configs, args.Paths)
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(configTempDir)

	spec, cfg, cfgData, err := s.loadBacktestRunSpec(paths)
	if err != nil {
		return nil, err
	}
	hashVal := textx.MD5(cfgData)[:10]
	backtestRoot := s.BacktestDir()
	basePath := filepath.Join(backtestRoot, hashVal)
	// Reserve the output before writing the config. Mkdir is the allocation
	// operation, so concurrent submissions of the same configuration receive
	// hash, hash_1, hash_2, ... without sharing report files.
	absPath, err := config.AllocateOutputDir(basePath)
	if err != nil {
		return nil, err
	}
	keepOutput := false
	backupAbs := ""
	backupOwned := false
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
		_ = os.RemoveAll(absPath)
		return nil, err
	}
	taskPath := filepath.ToSlash(relPath)
	btPath := fmt.Sprintf("$backtest/%s", taskPath)

	// Keep the old UI "backup" action useful: archive the original hash
	// directory under a unique path before adding the newly allocated task.
	// The new run always writes to its reserved directory, so backup/overwrite
	// can never truncate another task's reports.
	cfgPath := filepath.Join(absPath, "config.yml")
	baseConfigPath := filepath.Join(basePath, "config.yml")
	if fsx.Exists(baseConfigPath) && args.DupMode == "backup" {
		oldTasks, err2 := qu.FindTasks(context.Background(), ormu.FindTasksParams{
			Mode: "backtest",
			Path: hashVal,
		})
		if err2 != nil {
			return nil, err2
		}
		var old *ormu.Task
		if len(oldTasks) > 0 {
			old = oldTasks[0]
		}
		backupBase := hashVal + "_bak"
		if old != nil {
			backupBase = hashVal + "_" + strconv.FormatInt(old.ID, 10)
		}
		var allocErr error
		backupAbs, allocErr = config.AllocateOutputDir(filepath.Join(backtestRoot, backupBase))
		if allocErr != nil {
			_ = os.RemoveAll(absPath)
			return nil, allocErr
		}
		backupPathRel, relErr := filepath.Rel(backtestRoot, backupAbs)
		if relErr != nil {
			_ = os.RemoveAll(absPath)
			_ = os.RemoveAll(backupAbs)
			return nil, relErr
		}
		backupPath := filepath.ToSlash(backupPathRel)
		if err = fsx.CopyDir(basePath, backupAbs); err != nil {
			_ = os.RemoveAll(absPath)
			_ = os.RemoveAll(backupAbs)
			return nil, err
		}
		if old != nil {
			err = qu.SetTaskPath(context.Background(), ormu.SetTaskPathParams{
				ID:   old.ID,
				Path: backupPath,
			})
			if err != nil {
				return nil, err
			}
			// Once the old row points at the copied directory, that row owns the
			// backup even if registering the new task fails below. Keep it in that
			// case; otherwise the old task would reference a deleted report.
			backupOwned = true
		}
	}
	if writeErr := config.WriteConfigAtomic(cfgPath, nil, cfgData); writeErr != nil {
		return nil, writeErr
	}

	// 构建回测参数
	btArgs := report.BacktestArgs(spec, btPath, args.Separate)

	startAt, stopAt := int64(0), int64(0)
	if cfg.TimeRange != nil {
		startAt, stopAt = cfg.TimeRange.StartMS, cfg.TimeRange.EndMS
	}
	task, err := qu.AddTask(ctx, ormu.AddTaskParams{
		Mode:     "backtest",
		Path:     taskPath,
		Args:     btArgs,
		Config:   string(cfgData),
		Strats:   strings.Join(cfg.Strats(), ","),
		Periods:  strings.Join(cfg.RunTimeFrames(), ","),
		Pairs:    cfg.ShowPairs(),
		CreateAt: btime.UTCStamp(),
		StartAt:  startAt,
		StopAt:   stopAt,
		Status:   ormu.BtStatusInit,
		Progress: 0,
	})
	if err != nil {
		return nil, err
	}
	if tx != nil {
		if err := submission.finish(ctx, tx, task.ID); err != nil {
			return nil, err
		}
	}
	s.logger().Info("add backtest", zap.Int64("id", task.ID), zap.String("path", taskPath))

	// 通知任务调度器有新任务
	// If there was no old database row, the backup has no owner until this new
	// task is accepted. Preserve it only after AddTask succeeds; failures before
	// that point are cleaned by the defer above.
	if backupAbs != "" && !backupOwned {
		backupOwned = true
	}
	keepOutput = true
	select {
	case <-s.ctx.Done():
		if submission == nil {
			return nil, context.Canceled
		}
	case s.notify <- task:
	}

	return task, nil
}
