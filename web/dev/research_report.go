package dev

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/workspace/fail"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/gofiber/fiber/v2"
)

func withResearchRuntime(info string, elapsed time.Duration) string {
	return wresearch.WithRuntime(info, elapsed)
}

type benchmarkArgs struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"gt=0"`
	Symbol string `json:"symbol,omitempty" query:"symbol"`
}

func (s *DevServer) getResearchCurve(ctx context.Context, args btTaskID) (*report.Curve, error) {
	curve, err := s.reports().Curve(ctx, args.TaskID)
	return curve, reportErr(err)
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
