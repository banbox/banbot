package sched

import (
	"errors"
	"os"
	"path/filepath"
	"strconv"
)

// ErrExecuting means another live process holds the execution lease of the task.
var ErrExecuting = errors.New("task has a live executor")

const leaseDir = ".dev-task-executions"

// Lease is the exclusive execution lock of one task: a locked file below the data directory that
// child processes inherit, so the lock outlives a supervisor that exits while its child still runs.
type Lease struct {
	root *os.Root
	file *os.File
	name string
}

// Acquire takes the execution lease of task id, or fails with ErrExecuting when it is held.
func Acquire(dataDir string, id int64) (*Lease, error) {
	dir := filepath.Join(dataDir, leaseDir)
	if err := os.Mkdir(dir, 0700); err != nil && !errors.Is(err, os.ErrExist) {
		return nil, err
	}
	if err := RealDir(dir); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}
	name := strconv.FormatInt(id, 10) + ".lock"
	file, err := lockFile(root, name)
	if err != nil {
		root.Close()
		return nil, err
	}
	return &Lease{root: root, file: file, name: name}, nil
}

// Close releases the lease. A running row is never published before its owner holds the lease,
// and a task ID is never restarted: a replacement receives a new task ID.
func (l *Lease) Close() {
	_ = l.root.Remove(l.name)
	_ = l.file.Close()
	_ = l.root.Close()
}

// RealDir fails unless dir is a real directory (not a symlink or a file).
func RealDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if !info.IsDir() {
		return &Fault{Kind: ErrInvalid, Msg: "invalid output directory"}
	}
	return nil
}
