package backtest

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/workspace/devapi"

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
	return curve, devapi.ReportErr(err)
}

func (s *Handlers) GetBacktestBenchmark(ctx context.Context, args benchmarkArgs) (map[string]any, error) {
	out, err := wresearch.BacktestBenchmark(ctx, s.Reports(), s.Data, s.DataDir(), args.TaskID, args.Symbol)
	return out, devapi.ReportErr(HttpFailure(err))
}

func asFailure(err error) *fail.Error {
	var failure *fail.Error
	if errors.As(err, &failure) {
		return failure
	}
	return nil
}

// HttpFailure gives a workspace failure that carries an HTTP status the equivalent fiber error.
func HttpFailure(err error) error {
	if failure := asFailure(err); failure != nil && failure.Status != 0 {
		return fiber.NewError(failure.Status, failure.Reason)
	}
	return err
}
