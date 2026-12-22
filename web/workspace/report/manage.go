package report

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/pkg/fsx"
	utils2 "github.com/banbox/banexg/utils"
	"go.uber.org/zap"
)

// DeleteResult counts the report directories removed and those that failed.
type DeleteResult struct {
	Success int `json:"success"`
	Fail    int `json:"fail"`
}

// Delete removes the report directories and task rows of the tasks named by ids and of every task
// stored under one of the path hashes. Failures of single tasks are logged and counted.
func Delete(ctx context.Context, qu *ormu.Queries, layout Layout, ids []int64, hashes []string, log *zap.Logger) (DeleteResult, error) {
	files := make(map[string]bool)
	tasks := make([]int64, 0, len(ids))
	seen := make(map[int64]struct{}, len(ids))
	add := func(id int64) {
		if _, ok := seen[id]; !ok {
			seen[id] = struct{}{}
			tasks = append(tasks, id)
		}
	}
	fail := 0
	for _, id := range ids {
		task, err := qu.GetTask(ctx, id)
		if err != nil {
			fail++
			log.Error("query task fail", zap.Int64("id", id), zap.Error(err))
			continue
		}
		if task.Status == ormu.BtStatusRunning {
			// its process still writes the report and holds a slot: cancel it first
			fail++
			log.Warn("skip deleting a running task", zap.Int64("id", id))
			continue
		}
		add(id)
		if task.Path == "" {
			continue
		}
		path, err := layout.BaseDir(task)
		if err != nil {
			fail++
			log.Error("invalid backtest task path", zap.Int64("id", id), zap.String("path", task.Path), zap.Error(err))
			continue
		}
		files[path] = fsx.Exists(path)
	}
	for _, hash := range hashes {
		path, err := layout.BaseDir(&ormu.Task{Path: hash})
		if err != nil {
			return DeleteResult{}, &ArgError{Field: "hashes", Message: fmt.Sprintf("invalid backtest path: %v", err)}
		}
		rows, findErr := qu.FindTasks(ctx, ormu.FindTasksParams{Path: hash})
		if findErr != nil {
			log.Error("FindTasks by hash fail", zap.String("hash", hash), zap.Error(findErr))
			files[path] = fsx.Exists(path)
			continue
		}
		if slices.ContainsFunc(rows, func(r *ormu.Task) bool { return r.Status == ormu.BtStatusRunning }) {
			fail++
			log.Warn("skip deleting a running task", zap.String("hash", hash))
			continue
		}
		files[path] = fsx.Exists(path)
		for _, r := range rows {
			add(r.ID)
		}
	}
	fileFails := 0
	for path, exist := range files {
		if exist && fsx.RemovePath(path, true) != nil {
			log.Error("delete fail", zap.String("path", path))
			fail++
			fileFails++
		}
	}
	if len(tasks) > 0 {
		if err := qu.DelTasks(ctx, tasks); err != nil {
			log.Error("delete records fail", zap.Error(err))
		}
	}
	return DeleteResult{Success: max(0, len(files)-fileFails), Fail: fail}, nil
}

// Options is the filter choices the stored tasks offer: strategies by use count, periods by length
// and UTC date ranges.
type Options struct {
	Strats  []core.StrVal[int] `json:"strats"`
	Periods []string           `json:"periods"`
	Ranges  []string           `json:"ranges"`
}

// TaskOptions summarises the stored task options.
func TaskOptions(rows []*ormu.GetTaskOptionsRow) Options {
	stratCount := make(map[string]int)
	periodSecs := make(map[string]int)
	dates := make(map[string]bool)
	for _, o := range rows {
		for _, name := range strings.Split(o.Strats, ",") {
			if name = strings.TrimSpace(name); name != "" {
				stratCount[name]++
			}
		}
		for _, p := range strings.Split(o.Periods, ",") {
			if p = strings.TrimSpace(p); p != "" {
				periodSecs[p] = utils2.TFToSecs(p)
			}
		}
		if o.StartAt > 0 && o.StopAt > 0 {
			// The browser sends this string back as a UTC task filter.
			dates[btime.ToDateStr(o.StartAt, "20060102")+"-"+btime.ToDateStr(o.StopAt, "20060102")] = true
		}
	}
	out := Options{Strats: make([]core.StrVal[int], 0, len(stratCount)), Periods: make([]string, 0, len(periodSecs)), Ranges: make([]string, 0, len(dates))}
	for name, v := range stratCount {
		out.Strats = append(out.Strats, core.StrVal[int]{Str: name, Val: v})
	}
	for p := range periodSecs {
		out.Periods = append(out.Periods, p)
	}
	for d := range dates {
		out.Ranges = append(out.Ranges, d)
	}
	sort.Slice(out.Strats, func(i, j int) bool { return out.Strats[i].Val > out.Strats[j].Val })
	sort.SliceStable(out.Periods, func(i, j int) bool { return periodSecs[out.Periods[i]] < periodSecs[out.Periods[j]] })
	sort.Strings(out.Ranges)
	return out
}
