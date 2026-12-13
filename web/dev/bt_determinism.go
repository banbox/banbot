package dev

import (
	"context"

	"github.com/banbox/banbot/opt/repro"
	"github.com/gofiber/fiber/v2"
)

type btDeterminismArgs struct {
	LeftTaskID  int64 `json:"left_task_id" query:"left_task_id" validate:"gt=0" jsonschema:"Left completed backtest task ID"`
	RightTaskID int64 `json:"right_task_id" query:"right_task_id" validate:"gt=0" jsonschema:"Right completed backtest task ID"`
}

func (s *DevServer) getBacktestDeterminism(ctx context.Context, args btDeterminismArgs) (repro.Comparison, error) {
	if args.LeftTaskID == args.RightTaskID {
		return repro.Comparison{}, fiber.NewError(fiber.StatusBadRequest, "expected two distinct positive backtest task IDs")
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return repro.Comparison{}, connErr
	}
	defer conn.Close()
	left, err := getBacktestTask(ctx, qu, args.LeftTaskID)
	if err != nil {
		return repro.Comparison{}, err
	}
	right, err := getBacktestTask(ctx, qu, args.RightTaskID)
	if err != nil {
		return repro.Comparison{}, err
	}
	result, err := s.reports().Layout().Determinism(ctx, left, right)
	return result, reportErr(err)
}
