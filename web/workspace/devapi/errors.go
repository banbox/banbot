// Package devapi holds the transport glue of the dev REST routes and MCP tools: the mapping of workspace
// failures to API errors, the operation metadata builders, the route mounting guards and the MCP argument types.
package devapi

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/gofiber/fiber/v2"
)

// FaultError maps a workspace Fault kind to the HTTP status handlers reply with.
func FaultError(err error) error {
	var fault *sched.Fault
	if !errors.As(err, &fault) {
		return err
	}
	switch {
	case errors.Is(fault.Kind, sched.ErrNotFound):
		return fiber.NewError(fiber.StatusNotFound, fault.Msg)
	case errors.Is(fault.Kind, sched.ErrConflict):
		return fiber.NewError(fiber.StatusConflict, fault.Msg)
	case errors.Is(fault.Kind, sched.ErrBusy):
		return fiber.NewError(fiber.StatusTooManyRequests, fault.Msg)
	case errors.Is(fault.Kind, sched.ErrUnavailable):
		return fiber.NewError(fiber.StatusServiceUnavailable, fault.Msg)
	default:
		return fiber.NewError(fiber.StatusBadRequest, fault.Msg)
	}
}

// StatusToolError maps the HTTP status a REST handler would have set to the tool error code MCP callers see;
// the message is bounded to one line.
func StatusToolError(status int, msg string) *mcp.ToolError {
	te := &mcp.ToolError{Stage: "request", Reason: fail.Bounded(msg)}
	if te.Reason == "" {
		te.Reason = fmt.Sprintf("request failed (%d)", status)
	}
	switch status {
	case 400, 422:
		te.Code, te.Stage = mcp.CodeInvalidArgument, "validation"
	case 401, 403:
		te.Code, te.Stage = mcp.CodeForbidden, "authorization"
	case 404:
		te.Code, te.Stage = mcp.CodeNotFound, "lookup"
	case 409:
		te.Code, te.Stage = mcp.CodeConflict, "conflict"
	case 429:
		te.Code, te.Stage, te.Retryable, te.RetryAfterMS = mcp.CodeRateLimited, "rate_limit", true, 1000
	default:
		te.Code = mcp.CodeUnavailable
	}
	return te
}

// FiberToolError maps the *fiber.Error a core function returns to the tool error of its status;
// other errors pass through for the registry to classify.
func FiberToolError(err error) error {
	var fe *fiber.Error
	if errors.As(err, &fe) {
		te := StatusToolError(fe.Code, fe.Message)
		te.Status = fe.Code // REST keeps the status the core chose
		return te
	}
	return err
}

// WorkspaceError maps the error of a workspace package to the shared API error. An explicit status is kept
// for REST and the failing form fields travel as details; otherwise the failure Kind picks the code.
func WorkspaceError(err error) error {
	var f *fail.Error
	if !errors.As(err, &f) {
		return err
	}
	if f.Status != 0 {
		te := StatusToolError(f.Status, f.Reason)
		te.Status, te.Field = f.Status, f.Field
		if len(f.Fields) > 0 {
			te.Details = f.Fields
		}
		return te
	}
	out := &mcp.ToolError{Stage: f.Stage, Field: f.Field, Reason: f.Reason}
	switch f.Kind {
	case fail.KindInvalid:
		out.Code, out.Stage = mcp.CodeInvalidArgument, "validation"
	case fail.KindNotFound:
		out.Code, out.Stage = mcp.CodeNotFound, "lookup"
	case fail.KindUnavailable:
		out.Code, out.Stage = mcp.CodeUnavailable, "execution"
	case fail.KindConflict:
		out.Code, out.Stage = mcp.CodeConflict, "conflict"
	case fail.KindForbidden:
		out.Code, out.Stage = mcp.CodeForbidden, "authorization"
	case fail.KindBusy:
		out.Code, out.Stage, out.Retryable, out.RetryAfterMS = mcp.CodeInProgress, "submission", true, 1000
	}
	return out
}

// ReportErr maps the errors of the report readers to the transport errors of the web API.
func ReportErr(err error) error {
	var arg *report.ArgError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &arg):
		return op.Invalid(arg.Field, arg.Message)
	case errors.Is(err, report.ErrNotFound):
		return fiber.NewError(http.StatusNotFound, err.Error())
	case errors.Is(err, report.ErrCancelled), errors.Is(err, report.ErrConflict):
		return fiber.NewError(http.StatusConflict, err.Error())
	case errors.Is(err, report.ErrUnavailable):
		return fiber.NewError(http.StatusServiceUnavailable, err.Error())
	case errors.Is(err, report.ErrUnprocessable):
		return fiber.NewError(http.StatusUnprocessableEntity, err.Error())
	case errors.Is(err, report.ErrNotText):
		return fiber.NewError(http.StatusBadRequest, err.Error())
	}
	return err
}

// McpError is a tool error of one stage and field.
func McpError(stage, field, reason string) error {
	return &mcp.ToolError{Stage: stage, Field: field, Reason: reason}
}

// McpSubmissionError maps idempotency-key failures to tool errors; other errors pass through.
func McpSubmissionError(err error) error {
	switch {
	case errors.Is(err, tasks.ErrKeyReused):
		return &mcp.ToolError{Code: mcp.CodeConflict, Stage: "conflict", Field: "idempotency_key", Reason: "key already used with different arguments"}
	case errors.Is(err, tasks.ErrOriginalRemoved):
		return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: "idempotency_key", Reason: err.Error()}
	}
	return err
}

// McpResearchTaskError classifies the failure of a research task tool.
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
	if issues := config.IssuesOf(err); len(issues) > 0 {
		// A rejected configuration is the caller's to fix, not an internal fault.
		parts := make([]string, len(issues))
		for i := range issues {
			parts[i] = issues[i].Field + ": " + issues[i].Message
		}
		return &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: field,
			Reason: fail.Bounded(strings.Join(parts, "; ")), Details: issues}
	}
	return &mcp.ToolError{Code: mcp.CodeInternal, Stage: stage, Field: field, Reason: "research task operation failed"}
}

// BacktestDraftSubmitError hides the detail of a failed draft submission.
func BacktestDraftSubmitError(err error) error {
	var failure *fiber.Error
	if errors.As(err, &failure) && failure.Code < 500 {
		return fiber.NewError(failure.Code, "backtest draft failed validation")
	}
	return fiber.NewError(fiber.StatusBadRequest, "could not submit backtest draft")
}
