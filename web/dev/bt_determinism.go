package dev

import (
	"context"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/opt/repro"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

type btDeterminismArgs struct {
	LeftTaskID  int64 `json:"left_task_id" query:"left_task_id" validate:"gt=0" jsonschema:"Left completed backtest task ID"`
	RightTaskID int64 `json:"right_task_id" query:"right_task_id" validate:"gt=0" jsonschema:"Right completed backtest task ID"`
}

func (s *DevServer) getBacktestDeterminism(c *fiber.Ctx) error {
	var args btDeterminismArgs
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}
	result, err := s.compareBacktestResults(c.UserContext(), args)
	if err != nil {
		return err
	}
	return c.JSON(fiber.Map{"data": result})
}

func (s *DevServer) compareBacktestResults(ctx context.Context, args btDeterminismArgs) (repro.Comparison, error) {
	if args.LeftTaskID <= 0 || args.RightTaskID <= 0 || args.LeftTaskID == args.RightTaskID {
		return repro.Comparison{}, fiber.NewError(fiber.StatusBadRequest, "expected two distinct positive backtest task IDs")
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return repro.Comparison{}, connErr
	}
	defer conn.Close()
	baseDir, err := filepath.Abs(s.BacktestDir())
	if err != nil {
		return repro.Comparison{}, err
	}
	root, err := os.OpenRoot(baseDir)
	if err != nil {
		return repro.Comparison{}, err
	}
	defer root.Close()
	open := func(id int64) (*os.Root, error) {
		task, err := getBacktestTask(ctx, qu, id)
		if err != nil {
			return nil, err
		}
		if task.Status != ormu.BtStatusDone {
			return nil, fiber.NewError(fiber.StatusConflict, "both backtests must be complete")
		}
		taskDir, err := s.taskBaseDir(task)
		if err != nil {
			return nil, fiber.NewError(fiber.StatusUnprocessableEntity, "invalid backtest report location")
		}
		rel, err := filepath.Rel(baseDir, taskDir)
		if err != nil {
			return nil, err
		}
		report, err := root.OpenRoot(rel)
		if err != nil {
			return nil, fiber.NewError(fiber.StatusUnprocessableEntity, "backtest report directory unavailable")
		}
		return report, nil
	}
	left, err := open(args.LeftTaskID)
	if err != nil {
		return repro.Comparison{}, err
	}
	defer left.Close()
	right, err := open(args.RightTaskID)
	if err != nil {
		return repro.Comparison{}, err
	}
	defer right.Close()
	comparison, err := repro.Compare(ctx, left.FS(), right.FS())
	if err != nil {
		return repro.Comparison{}, fiber.NewError(fiber.StatusUnprocessableEntity,
			"unable to compare reports: "+boundedDiagnostic(err.Error()))
	}
	return comparison, nil
}
