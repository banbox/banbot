package common

import (
	"errors"

	"github.com/gofiber/fiber/v2"
)

func BacktestDraftSubmitError(err error) error {
	var failure *fiber.Error
	if errors.As(err, &failure) && failure.Code < 500 {
		return fiber.NewError(failure.Code, "backtest draft failed validation")
	}
	return fiber.NewError(fiber.StatusBadRequest, "could not submit backtest draft")
}
