package mcp

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
)

const (
	CodeInvalidArgument = "invalid_argument"
	CodeNotFound        = "not_found"
	CodeForbidden       = "forbidden"
	CodeConflict        = "conflict"
	CodeInProgress      = "in_progress"
	CodeRateLimited     = "rate_limited"
	CodeUnavailable     = "unavailable"
	CodeInternal        = "internal"
)

type ToolError struct {
	Code         string `json:"code"`
	Stage        string `json:"stage"`
	Field        string `json:"field"`
	Reason       string `json:"reason"`
	Retryable    bool   `json:"retryable"`
	RetryAfterMS int64  `json:"retry_after_ms"`
	Details      any    `json:"details,omitempty"`
}

func (e *ToolError) Error() string { return fmt.Sprintf("%s (%s): %s", e.Stage, e.Field, e.Reason) }

func normalizeError(err error) *ToolError {
	var failure *ToolError
	if errors.As(err, &failure) {
		copy := *failure
		if copy.Code == "" {
			switch copy.Stage {
			case "validation", "preflight":
				copy.Code = CodeInvalidArgument
			case "lookup":
				copy.Code = CodeNotFound
			case "authorization":
				copy.Code = CodeForbidden
			case "conflict":
				copy.Code = CodeConflict
			case "rate_limit":
				copy.Code, copy.Retryable, copy.RetryAfterMS = CodeRateLimited, true, 1000
			default:
				copy.Code = CodeUnavailable
			}
		}
		return &copy
	}
	switch {
	case errors.Is(err, fs.ErrNotExist):
		return &ToolError{Code: CodeNotFound, Stage: "lookup", Reason: "resource was not found"}
	case errors.Is(err, fs.ErrPermission):
		return &ToolError{Code: CodeForbidden, Stage: "authorization", Reason: "access denied"}
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		return &ToolError{Code: CodeUnavailable, Stage: "execution", Reason: "request interrupted", Retryable: true, RetryAfterMS: 1000}
	default:
		return &ToolError{Code: CodeInternal, Stage: "execution", Reason: "operation failed"}
	}
}
