package report

import (
	"bufio"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"time"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/orm/ormu"
)

const (
	lifecycleTimeout   = 5 * time.Second
	lifecycleMaxEvents = 128
)

// Lifecycle reads the recorded events of one order of a finished backtest. result selects the
// report directory of a multi-report task; truncated is set when the order has more events than
// the page carries.
func (l Layout) Lifecycle(ctx context.Context, task *ormu.Task, result int, orderID int64) (events []opt.BacktestLifecycleEvent, truncated bool, err error) {
	ctx, cancel := context.WithTimeout(ctx, lifecycleTimeout)
	defer cancel()
	if task.Status != ormu.BtStatusDone {
		return nil, false, ErrNotFound
	}
	dirs, err := l.ReportDirs(task)
	if err != nil {
		return nil, false, err
	}
	if result >= len(dirs) {
		return nil, false, ErrNotFound
	}
	root, rootDir, err := l.OpenBacktestRoot()
	if err != nil {
		return nil, false, err
	}
	if root == nil {
		return nil, false, ErrNotFound
	}
	defer root.Close()
	relative, err := filepath.Rel(rootDir, dirs[result])
	if err != nil {
		return nil, false, err
	}
	path := filepath.Join(relative, opt.BacktestLifecycleFile)
	info, err := root.Stat(path)
	if os.IsNotExist(err) || err == nil && !info.Mode().IsRegular() {
		return nil, false, ErrNotFound
	}
	if err != nil {
		return nil, false, err
	}
	detail, err := root.Stat(filepath.Join(relative, "detail.json"))
	if os.IsNotExist(err) {
		return nil, false, ErrNotFound
	}
	if err != nil {
		return nil, false, err
	}
	// a lifecycle file older than the report belongs to a previous run
	if !detail.Mode().IsRegular() || info.ModTime().Before(detail.ModTime()) {
		return nil, false, ErrNotFound
	}
	file, err := root.Open(path)
	if os.IsNotExist(err) {
		return nil, false, ErrNotFound
	}
	if err != nil {
		return nil, false, err
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	for scanner.Scan() {
		if ctx.Err() != nil {
			return nil, false, ErrUnavailable
		}
		var event opt.BacktestLifecycleEvent
		if err := json.Unmarshal(scanner.Bytes(), &event); err != nil {
			return nil, false, err
		}
		if event.OrderID != orderID {
			continue
		}
		if len(events) == lifecycleMaxEvents {
			return events, true, nil
		}
		events = append(events, event)
	}
	if err := scanner.Err(); err != nil {
		return nil, false, err
	}
	if len(events) == 0 {
		return nil, false, ErrNotFound
	}
	return events, false, nil
}
