package sched

import (
	"bytes"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"go.uber.org/zap"
)

// Stored task configurations (the result directory and the task row) hold no credential: see config.SnapshotText.
// A run gets them from memory (the submission of this process), else from the local configuration, through a
// private file that exists only while it runs.

// runConfigDir holds those files, below the data directory. "$" paths keep task arguments free of spaces.
const runConfigDir = ".run-config"

// HoldSecrets is holdSecrets for a submitter that stored its own task rows.
func (s *Scheduler) HoldSecrets(id int64, full, stored []byte) { s.holdSecrets(id, full, stored) }

// holdSecrets remembers a submitted configuration whose stored form lost credentials.
func (s *Scheduler) holdSecrets(id int64, full, stored []byte) {
	if bytes.Equal(full, stored) {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.secrets[id] = full
}

func (s *Scheduler) forgetSecrets(id int64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.secrets, id)
}

// WithSecrets completes a stored configuration from the local one. An unreadable local configuration leaves it as
// it is: the run then reports what it lacks.
func (s *Scheduler) WithSecrets(stored []byte) ([]byte, error) {
	if s.deps.LocalConfig == nil {
		return stored, nil
	}
	local, err := s.deps.LocalConfig()
	if err != nil {
		s.logger().Warn("local configuration unavailable, running the stored one", zap.Error(err))
		return stored, nil
	}
	return config.RestoreSecrets(stored, local)
}

// runConfig writes the private configuration of one run. path is empty when the stored file at storedPath is
// complete (or absent: the run reports that itself); cleanup removes the file.
func (s *Scheduler) runConfig(id int64, storedPath string) (path string, cleanup func(), err error) {
	cleanup = func() {}
	stored, readErr := os.ReadFile(storedPath)
	if readErr != nil {
		return "", cleanup, nil
	}
	s.mu.Lock()
	full := s.secrets[id]
	s.mu.Unlock()
	if full == nil {
		if full, err = s.WithSecrets(stored); err != nil {
			return "", cleanup, err
		}
	}
	if bytes.Equal(full, stored) {
		return "", cleanup, nil
	}
	dir := filepath.Join(s.deps.DataDir(), runConfigDir)
	if err := os.MkdirAll(dir, 0700); err != nil {
		return "", cleanup, err
	}
	file, err := os.CreateTemp(dir, strconv.FormatInt(id, 10)+"-*.yml")
	if err != nil {
		return "", cleanup, err
	}
	cleanup = func() {
		_ = os.Remove(file.Name())
		s.forgetSecrets(id)
	}
	_, err = file.Write(full)
	if closeErr := file.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		cleanup()
		return "", func() {}, err
	}
	return file.Name(), cleanup, nil
}

// replaceConfigArg points the value of the first --config at path.
func replaceConfigArg(args []string, path string) {
	if i := slices.Index(args, "--config"); i >= 0 && i+1 < len(args) {
		args[i+1] = path
	}
}

// runTask is the task as it must be run: with its --config naming the private file when the stored configuration
// lacks credentials.
func (s *Scheduler) runTask(task *ormu.Task) (*ormu.Task, func(), error) {
	args := strings.Split(task.Args, " ")
	i := slices.Index(args, "--config")
	if i < 0 || i+1 >= len(args) || !strings.HasPrefix(args[i+1], "$backtest/") {
		return task, func() {}, nil
	}
	stored := filepath.Join(s.deps.BacktestDir(), filepath.FromSlash(strings.TrimPrefix(args[i+1], "$backtest/")))
	path, cleanup, err := s.runConfig(task.ID, stored)
	if err != nil || path == "" {
		return task, cleanup, err
	}
	replaceConfigArg(args, "$"+runConfigDir+"/"+filepath.Base(path))
	run := *task
	run.Args = strings.Join(args, " ")
	return &run, cleanup, nil
}

// ScrubStoredSecrets removes the credentials that earlier versions left in result directories and task rows (a
// failed or cancelled run kept the submitted configuration), and the private files of runs that died. Configurations
// of running tasks are left to their owner. It changes nothing on a clean workspace.
func (s *Scheduler) ScrubStoredSecrets() error {
	_, conn, connErr := s.deps.Conn()
	if connErr != nil {
		return connErr
	}
	defer conn.Close()
	ctx := s.deps.Ctx
	rows, err := conn.QueryContext(ctx, `SELECT id, status, mode, path, config FROM task`)
	if err != nil {
		return err
	}
	type row struct {
		id, status         int64
		mode, path, config string
	}
	var all []row
	for rows.Next() {
		var r row
		if err := rows.Scan(&r.id, &r.status, &r.mode, &r.path, &r.config); err != nil {
			_ = rows.Close()
			return err
		}
		all = append(all, r)
	}
	if err := rows.Close(); err != nil {
		return err
	}
	running := map[string]bool{}
	rewritten := 0
	for _, r := range all {
		if r.status == ormu.BtStatusRunning {
			running[r.mode+"/"+r.path] = true
			continue
		}
		clean, changed, err := config.SnapshotText([]byte(r.config))
		if err != nil {
			s.logger().Warn("scrub task configuration", zap.Int64("task_id", r.id), zap.Error(err))
			continue
		}
		if !changed {
			continue
		}
		if _, err := conn.ExecContext(ctx, `UPDATE task SET config=? WHERE id=?`, string(clean), r.id); err != nil {
			return err
		}
		rewritten++
	}
	if rewritten > 0 {
		// drop the old text from the free pages of the database file
		if _, err := conn.ExecContext(ctx, `VACUUM`); err != nil {
			s.logger().Warn("compact task database after scrubbing", zap.Error(err))
		}
	}
	files := s.scrubFiles(s.deps.BacktestDir(), tasks.ModeBacktest, running) +
		s.scrubFiles(filepath.Join(s.deps.DataDir(), tasks.ModeOptimize), tasks.ModeOptimize, running)
	s.removeStaleRunConfigs()
	if rewritten+files > 0 {
		s.logger().Info("removed credentials from stored task configurations", zap.Int("rows", rewritten),
			zap.Int("files", files))
	}
	return nil
}

// scrubFiles rewrites the config.yml files of the task directories below root (and of their policy
// sub-directories) and returns how many changed. Symlinks are not followed.
func (s *Scheduler) scrubFiles(root, mode string, running map[string]bool) int {
	changed := 0
	var walk func(rel string, depth int)
	walk = func(rel string, depth int) {
		entries, err := os.ReadDir(filepath.Join(root, rel))
		if err != nil {
			return
		}
		for _, entry := range entries {
			name := filepath.Join(rel, entry.Name())
			if entry.IsDir() && depth < 2 {
				if !running[mode+"/"+filepath.ToSlash(name)] {
					walk(name, depth+1)
				}
			} else if entry.Type().IsRegular() && entry.Name() == "config.yml" && rel != "" {
				done, err := scrubFile(filepath.Join(root, name))
				if err != nil {
					s.logger().Warn("scrub stored configuration", zap.String("path", filepath.Join(root, name)), zap.Error(err))
				}
				if done {
					changed++
				}
			}
		}
	}
	walk("", 0)
	return changed
}

func scrubFile(path string) (bool, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return false, err
	}
	clean, changed, err := config.SnapshotText(data)
	if err != nil || !changed {
		return false, err
	}
	// the listing shows the time a report was made: keep it
	info, err := os.Stat(path)
	if err != nil {
		return false, err
	}
	if err := config.WriteConfigAtomic(path, data, clean); err != nil {
		return false, err
	}
	return true, os.Chtimes(path, info.ModTime(), info.ModTime())
}

// removeStaleRunConfigs deletes the private files whose task no process is executing.
func (s *Scheduler) removeStaleRunConfigs() {
	dir := filepath.Join(s.deps.DataDir(), runConfigDir)
	entries, err := os.ReadDir(dir)
	if err != nil {
		return
	}
	for _, entry := range entries {
		text, _, _ := strings.Cut(entry.Name(), "-")
		id, err := strconv.ParseInt(text, 10, 64)
		if err != nil {
			continue
		}
		lease, err := s.Acquire(id)
		if err != nil {
			continue
		}
		_ = os.Remove(filepath.Join(dir, entry.Name()))
		lease.Close()
	}
}
