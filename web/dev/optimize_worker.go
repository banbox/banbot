package dev

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
	"go.uber.org/zap"
)

func (s *DevServer) startOptimizeScheduler() {
	s.wg.Go(func() {
		ticker := time.NewTicker(500 * time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-s.ctx.Done():
				return
			case <-ticker.C:
				if err := s.dispatchOptimize(); err != nil && s.ctx.Err() == nil {
					s.logger().Error("schedule optimization", zap.Error(err))
				}
			}
		}
	})
}

func (s *DevServer) dispatchOptimize() error {
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	// The backtest dispatcher checks capacity before reserving its slot.
	// Leave room for that single in-flight reservation.
	if len(s.runningBtTasks) >= maxBtTasks-1 {
		return nil
	}
	qu, conn, err := s.Conn()
	if err != nil {
		return err
	}
	defer conn.Close()
	var id int64
	queryErr := conn.QueryRowContext(s.ctx, `SELECT id FROM task WHERE mode=? AND status=? ORDER BY id LIMIT 1`,
		optimizeMode, ormu.BtStatusInit).Scan(&id)
	if errors.Is(queryErr, sql.ErrNoRows) {
		return nil
	}
	if queryErr != nil {
		return queryErr
	}
	task, taskErr := qu.GetTask(s.ctx, id)
	if taskErr != nil {
		return taskErr
	}
	lease, errLease := s.acquireTaskExecution(id)
	if errors.Is(errLease, errTaskExecuting) {
		return nil
	}
	if errLease != nil {
		return errLease
	}
	result, claimErr := conn.ExecContext(s.ctx, `UPDATE task SET status=?, progress=? WHERE id=? AND status=?`,
		ormu.BtStatusRunning, 0.01, id, ormu.BtStatusInit)
	if claimErr != nil {
		lease.close()
		return claimErr
	}
	claimed, claimErr := result.RowsAffected()
	if claimErr != nil || claimed != 1 {
		lease.close()
		return claimErr
	}
	// The nil entry owns a slot until the process starts or setup fails.
	s.runningBtTasks[id] = nil
	s.wg.Go(func() {
		defer lease.close()
		s.finishOptimize(id, s.runOptimizeTask(task, lease))
	})
	return nil
}

func (s *DevServer) runOptimizeTask(task *ormu.Task, lease *taskExecution) error {
	var launch optimizeLaunch
	if err := json.Unmarshal([]byte(task.Args), &launch); err != nil {
		return err
	}
	dir, err := s.optimizeDir(task)
	if err != nil {
		return err
	}
	exe, err := os.Executable()
	if err != nil {
		return err
	}
	cmd, err := s.newOptimizeCommand(exe, dir, launch)
	if err != nil {
		return err
	}
	log, err := os.OpenFile(filepath.Join(dir, "command.log"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	defer log.Close()
	cmd.Stdout, cmd.Stderr = log, log
	lease.attach(cmd)
	if err := s.startOptimizeCommand(task.ID, cmd); err != nil {
		return err
	}
	return cmd.Wait()
}

func (s *DevServer) newOptimizeCommand(exe, dir string, launch optimizeLaunch) (*exec.Cmd, error) {
	if len(launch.Args) == 0 || (launch.Args[0] != "optimize" && launch.Args[0] != "bt-opt") {
		return nil, fmt.Errorf("invalid optimization command")
	}
	args := append([]string{}, launch.Args...)
	args = append(args, "--config", filepath.Join(dir, "config.yml"))
	results := filepath.Join(dir, optimizeResultsDir)
	if args[0] == "optimize" {
		args = append(args, "--out", filepath.Join(results, "opt.log"))
	}
	launch.Settings.Dir = results
	settings, err := json.Marshal(launch.Settings)
	if err != nil {
		return nil, err
	}
	cmd := exec.CommandContext(s.ctx, exe, args...)
	cmd.Env = append(os.Environ(), opt.WorkbenchEnv+"="+string(settings), "BanDataDir="+s.DataDir(), "BanStratDir="+s.StrategyDir())
	configureOptimizeProcess(cmd)
	return cmd, nil
}

func (s *DevServer) startOptimizeCommand(id int64, cmd *exec.Cmd) error {
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	task, err := s.getOptimizeTask(s.ctx, id)
	if err != nil {
		return err
	}
	if task.Status != ormu.BtStatusRunning {
		return context.Canceled
	}
	if err := cmd.Start(); err != nil {
		return err
	}
	s.runningBtTasks[id] = cmd
	return nil
}

func (s *DevServer) finishOptimize(id int64, runErr error) {
	s.taskMu.Lock()
	defer s.taskMu.Unlock()
	delete(s.runningBtTasks, id)
	_, conn, connErr := s.Conn()
	if connErr != nil {
		s.logger().Error("finish optimization", zap.Error(connErr))
		return
	}
	defer conn.Close()
	status, message := ormu.BtStatusDone, ""
	if runErr != nil {
		status, message = ormu.BtStatusFail, runErr.Error()
	}
	_, err := conn.Exec(`UPDATE task SET status=?, progress=1, info=? WHERE id=? AND mode=? AND status=?`,
		status, message, id, optimizeMode, ormu.BtStatusRunning)
	if err != nil {
		s.logger().Error("finish optimization", zap.Int64("task", id), zap.Error(err))
	}
}
