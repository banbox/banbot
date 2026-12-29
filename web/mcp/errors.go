package mcp

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

const (
	CodeInvalidArgument = "invalid_argument"
	CodeUnauthorized    = "unauthorized"
	CodeNotFound        = "not_found"
	CodeForbidden       = "forbidden"
	CodeConflict        = "conflict"
	CodeInProgress      = "in_progress"
	CodeRateLimited     = "rate_limited"
	CodeUnavailable     = "unavailable"
	CodeInternal        = "internal"
)

// ToolError is the one error shape of every Web entry (HTTP, MCP, OpenAPI).
// Reason is the human message; HTTP bodies emit it as "message".
type ToolError struct {
	// Status overrides the HTTP status derived from Code; it never appears on the wire.
	Status       int    `json:"-"`
	Code         string `json:"code"`
	Stage        string `json:"stage"`
	Field        string `json:"field"`
	Reason       string `json:"reason"`
	Retryable    bool   `json:"retryable"`
	RetryAfterMS int64  `json:"retry_after_ms"`
	Details      any    `json:"details,omitempty"`
	// Next tells an agent what to do about the failure; MCP replies fill a default for some codes.
	Next string `json:"next,omitempty"`
}

var defaultNext = map[string]string{
	CodeUnauthorized: "Do not retry with the same credentials. Ask the user to reconnect this client with a valid token or password.",
	CodeForbidden:    "Do not retry or work around it. Tell the user which permission or approval is missing and let them decide.",
	CodeRateLimited:  "Wait (retry_after_ms when set) before retrying, and call less often.",
	CodeConflict:     "Read the current state (digest, version or status) again before deciding whether to retry. Reuse an idempotency_key only for an identical request.",
	CodeInProgress:   "The operation is still running. Check its status before calling again; do not start a duplicate.",
	CodeNotFound:     "Look the identifier up with the matching list tool; do not guess IDs.",
}

func (e *ToolError) Error() string { return fmt.Sprintf("%s (%s): %s", e.Stage, e.Field, e.Reason) }

// Message returns the human readable reason.
func (e *ToolError) Message() string { return e.Reason }

// HTTPStatus returns the response status of the error: Status when set, else the status of its Code.
func (e *ToolError) HTTPStatus() int {
	if e.Status != 0 {
		return e.Status
	}
	return StatusOfCode(e.Code)
}

// StatusOfCode is the single Code to HTTP status table.
func StatusOfCode(code string) int {
	switch code {
	case CodeInvalidArgument:
		return http.StatusBadRequest
	case CodeUnauthorized:
		return http.StatusUnauthorized
	case CodeForbidden:
		return http.StatusForbidden
	case CodeNotFound:
		return http.StatusNotFound
	case CodeConflict, CodeInProgress:
		return http.StatusConflict
	case CodeRateLimited:
		return http.StatusTooManyRequests
	case CodeUnavailable:
		return http.StatusServiceUnavailable
	default:
		return http.StatusInternalServerError
	}
}

// CodeOfStatus maps an HTTP status raised by transport middleware to a Code.
func CodeOfStatus(status int) string {
	switch {
	case status == http.StatusUnauthorized:
		return CodeUnauthorized
	case status == http.StatusForbidden:
		return CodeForbidden
	case status == http.StatusNotFound:
		return CodeNotFound
	case status == http.StatusConflict:
		return CodeConflict
	case status == http.StatusTooManyRequests:
		return CodeRateLimited
	case status == http.StatusServiceUnavailable || status == http.StatusBadGateway || status == http.StatusGatewayTimeout:
		return CodeUnavailable
	case status >= 400 && status < 500:
		return CodeInvalidArgument
	default:
		return CodeInternal
	}
}

// CodeOfErrs is the single errs.Code to Code table. Business errors that blame
// the request map to invalid_argument, so HTTP and MCP classify them alike.
func CodeOfErrs(err *errs.Error) string {
	switch err.Code {
	case errs.CodeParamInvalid, errs.CodeParamRequired, errs.CodeNotSupport, core.ErrBadConfig:
		return CodeInvalidArgument
	case errs.CodeDataNotFound, errs.CodeOrderNotFound:
		return CodeNotFound
	case errs.CodeUnauthorized:
		return CodeUnauthorized
	case errs.CodeForbidden:
		return CodeForbidden
	case errs.CodeRateLimit:
		return CodeRateLimited
	case errs.CodeDuplicateRequest:
		return CodeConflict
	case errs.CodeTimeout, errs.CodeCancel, errs.CodeSystemBusy, errs.CodeShutdown:
		return CodeUnavailable
	}
	if strings.HasPrefix(err.CodeName(), "Invalid") {
		return CodeInvalidArgument
	}
	return CodeInternal
}

// Classify converts any error to a ToolError, keeping detail in the message.
// MCP replies use normalizeError, which hides the detail of internal failures.
func Classify(err error) *ToolError {
	var failure *ToolError
	if errors.As(err, &failure) {
		return normalizeError(err)
	}
	var banErr *errs.Error
	if errors.As(err, &banErr) && banErr != nil {
		code := CodeOfErrs(banErr)
		failure := &ToolError{Code: code, Stage: "execution", Reason: banErr.Message()}
		if code == CodeUnavailable {
			failure.Retryable, failure.RetryAfterMS = true, 1000
		}
		return failure
	}
	out := normalizeError(err)
	if out.Code == CodeInternal && err != nil {
		out.Reason = err.Error()
	}
	return out
}

// normalizeError converts err to the ToolError of an MCP reply and fills the default next step.
func normalizeError(err error) *ToolError {
	failure := toolError(err)
	if failure.Next == "" {
		failure.Next = defaultNext[failure.Code]
	}
	return failure
}

func toolError(err error) *ToolError {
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
	var banErr *errs.Error
	if errors.As(err, &banErr) && banErr != nil {
		code := CodeOfErrs(banErr)
		if code == CodeInternal {
			return &ToolError{Code: code, Stage: "execution", Reason: "operation failed"}
		}
		failure := &ToolError{Code: code, Stage: "execution", Reason: banErr.Message()}
		if code == CodeUnavailable {
			failure.Retryable, failure.RetryAfterMS = true, 1000
		}
		return failure
	}
	// failures of the workspace packages carry the HTTP status they should be reported with
	var statusErr interface{ HTTPStatus() int }
	if errors.As(err, &statusErr) {
		status := statusErr.HTTPStatus()
		return &ToolError{Code: CodeOfStatus(status), Stage: "request", Reason: err.Error(), Status: status}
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
