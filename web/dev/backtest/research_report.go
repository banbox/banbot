package backtest

import (
	"context"
	"errors"
	"time"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"github.com/gofiber/fiber/v2"
)

type benchmarkArgs struct {
	TaskID int64  `json:"task_id" query:"task_id" validate:"gt=0"`
	Symbol string `json:"symbol,omitempty" query:"symbol"`
}

func (s *Handlers) GetResearchCurve(ctx context.Context, args BtTaskID) (*report.Curve, error) {
	curve, err := s.Reports().Curve(ctx, args.TaskID)
	return curve, common.ReportErr(err)
}

func (s *Handlers) GetBacktestBenchmark(parent context.Context, args benchmarkArgs) (map[string]any, error) {
	ctx, cancel := context.WithTimeout(parent, 10*time.Second)
	defer cancel()
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return nil, connErr
	}
	task, taskErr := GetBacktestTask(ctx, qu, args.TaskID)
	conn.Close()
	if taskErr != nil {
		return nil, taskErr
	}
	if task.Status != ormu.BtStatusDone {
		return nil, fiber.NewError(fiber.StatusBadRequest, "benchmark requires a completed report with a supported time window")
	}
	snapshot, snapshotErr := s.BacktestSnapshot(task)
	if snapshotErr != nil {
		return nil, snapshotErr
	}
	out, err := wresearch.Benchmark(parent, s.Data, s.DataDir(), wresearch.BenchmarkInput{
		StartMS: task.StartAt, EndMS: task.StopAt, Snapshot: snapshot, Symbol: args.Symbol})
	if err != nil {
		return nil, HttpFailure(err)
	}
	return out, nil
}

// HttpFailure gives a workspace failure that carries an HTTP status the equivalent fiber error.
func HttpFailure(err error) error {
	var failure *fail.Error
	if errors.As(err, &failure) && failure.Status != 0 {
		return fiber.NewError(failure.Status, failure.Reason)
	}
	return err
}
