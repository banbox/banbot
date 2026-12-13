package backtest

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/opt/repro"
	"github.com/gofiber/fiber/v2"
)

type BtDeterminismArgs struct {
	LeftTaskID  int64 `json:"left_task_id" query:"left_task_id" validate:"gt=0" jsonschema:"Left completed backtest task ID"`
	RightTaskID int64 `json:"right_task_id" query:"right_task_id" validate:"gt=0" jsonschema:"Right completed backtest task ID"`
}

func (s *Handlers) GetBacktestDeterminism(ctx context.Context, args BtDeterminismArgs) (repro.Comparison, error) {
	if args.LeftTaskID == args.RightTaskID {
		return repro.Comparison{}, fiber.NewError(fiber.StatusBadRequest, "expected two distinct positive backtest task IDs")
	}
	result, err := s.Reports().Determinism(ctx, args.LeftTaskID, args.RightTaskID)
	return result, devapi.ReportErr(err)
}
