package dev

import (
	"context"
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/web/workspace/fail"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"os"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/gofiber/fiber/v2"
)

func researchConfigFingerprint(snapshot string) any { return wresearch.ConfigFingerprint(snapshot) }

func researchInputFingerprint(task *ormu.Task, inputs map[string]any) any {
	return wresearch.InputFingerprint(inputs, task.StartAt, task.StopAt, task.Pairs, task.Periods, btSeparate(task))
}

func withResearchRuntime(info string, elapsed time.Duration) string {
	return wresearch.WithRuntime(info, elapsed)
}

func (s *DevServer) researchRunInfo(task *ormu.Task) map[string]any {
	row := s.btCompareRow(task)
	var runtime struct {
		RunDurationMS *int64
	}
	_ = json.Unmarshal([]byte(task.Info), &runtime)
	return map[string]any{"inputs": row.Inputs, "totalFee": row.Metrics["totFee"], "durationMS": runtime.RunDurationMS}
}

type benchmarkArgs struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"gt=0"`
	Symbol string `json:"symbol,omitempty" query:"symbol"`
}

type researchCurve struct {
	Plots struct {
		Labels []string  `json:"labels"`
		Real   []float64 `json:"real"`
	} `json:"plots"`
	DailyEquity [][2]float64 `json:"dailyEquity"`
}

func (s *DevServer) getResearchCurve(ctx context.Context, args btTaskID) (*researchCurve, error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	task, taskErr := getBacktestTask(ctx, qu, args.TaskID)
	conn.Close()
	if taskErr != nil {
		return nil, taskErr
	}
	if task.Status != ormu.BtStatusDone || btSeparate(task) {
		return nil, nil
	}
	dirs, err := s.taskReportDirs(task)
	if err != nil {
		return nil, err
	}
	if len(dirs) == 0 {
		return nil, nil
	}
	root, err := os.OpenRoot(firstReportDir(dirs, "detail.json"))
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer root.Close()
	file, err := root.Open("detail.json")
	if os.IsNotExist(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer file.Close()
	var curve researchCurve
	if err := json.NewDecoder(file).Decode(&curve); err != nil {
		return nil, err
	}
	return &curve, nil
}

func (s *DevServer) getBacktestBenchmark(ctx context.Context, args benchmarkArgs) (map[string]any, error) {
	out, err := s.getBacktestBenchmarkCore(ctx, args)
	if err != nil {
		return nil, err
	}
	return out, nil
}

func (s *DevServer) getBacktestBenchmarkCore(parent context.Context, args benchmarkArgs) (fiber.Map, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	task, taskErr := getBacktestTask(ctx, qu, args.TaskID)
	conn.Close()
	if taskErr != nil {
		return nil, taskErr
	}
	if task.Status != ormu.BtStatusDone {
		return nil, fiber.NewError(fiber.StatusBadRequest, "benchmark requires a completed report with a supported time window")
	}
	snapshot, snapshotErr := s.backtestSnapshot(task)
	if snapshotErr != nil {
		return nil, snapshotErr
	}
	out, err := wresearch.Benchmark(parent, s.Data, s.DataDir(), wresearch.BenchmarkInput{
		StartMS: task.StartAt, EndMS: task.StopAt, Snapshot: snapshot, Symbol: args.Symbol})
	if err != nil {
		return nil, httpFailure(err)
	}
	return out, nil
}

// httpFailure gives a workspace failure that carries an HTTP status the equivalent fiber error.
func httpFailure(err error) error {
	var failure *fail.Error
	if errors.As(err, &failure) && failure.Status != 0 {
		return fiber.NewError(failure.Status, failure.Reason)
	}
	return err
}
