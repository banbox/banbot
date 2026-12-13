package common

import (
	"context"
	"database/sql"
	"errors"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/gofiber/fiber/v2"
)

func McpResearchTaskError(err error, stage, field string) error {
	var toolErr *mcp.ToolError
	if errors.As(err, &toolErr) {
		return toolErr
	}
	if errors.Is(err, sql.ErrNoRows) {
		return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: field, Reason: "research task was not found"}
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	var httpErr *fiber.Error
	if errors.As(err, &httpErr) {
		code := mcp.CodeInternal
		switch httpErr.Code {
		case fiber.StatusBadRequest:
			code, stage = mcp.CodeInvalidArgument, "validation"
		case fiber.StatusForbidden:
			code, stage = mcp.CodeForbidden, "authorization"
		case fiber.StatusNotFound:
			code, stage = mcp.CodeNotFound, "lookup"
		case fiber.StatusConflict:
			code, stage = mcp.CodeConflict, "conflict"
		case fiber.StatusTooManyRequests:
			return &mcp.ToolError{Code: mcp.CodeRateLimited, Stage: "rate_limit", Field: field,
				Reason: fail.Bounded(httpErr.Message), Retryable: true, RetryAfterMS: 1000}
		case fiber.StatusServiceUnavailable:
			return &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: stage, Field: field,
				Reason: fail.Bounded(httpErr.Message), Retryable: true, RetryAfterMS: 1000}
		}
		return &mcp.ToolError{Code: code, Stage: stage, Field: field, Reason: fail.Bounded(httpErr.Message)}
	}
	return &mcp.ToolError{Code: mcp.CodeInternal, Stage: stage, Field: field, Reason: "research task operation failed"}
}
