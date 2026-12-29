// Package devapi holds the transport glue of the dev REST routes and MCP tools: the mapping of workspace
// failures to API errors, the operation metadata builders, the route mounting guards and the MCP argument types.
package devapi

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"regexp"
	"strings"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banbot/web/workspace/report"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/banbox/banexg/errs"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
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

// McpResearchTaskError classifies the failure of a research task tool. A mistake of the caller (arguments,
// configuration, a missing item) is told as it is, without server paths, with what to do next; anything else
// is reported generically with an ID that finds the full error in the server log.
func McpResearchTaskError(err error, stage, field string) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	out := researchTaskFailure(err, stage, field)
	if out == nil {
		id := rand.Text()[:8]
		log.Error("research task operation failed", zap.String("error_id", id), zap.String("stage", stage),
			zap.String("field", field), zap.String("error", config.RedactText(err.Error())))
		return &mcp.ToolError{Code: mcp.CodeInternal, Stage: stage, Field: field,
			Reason: "research task operation failed (error id " + id + ")"}
	}
	if out.Next == "" && (out.Code == mcp.CodeInvalidArgument || out.Stage == "validation") {
		out.Next = "Fix what the reason names and call the tool again."
		if out.Field == "configs" {
			out.Next = "Fix the configuration as the reason says, check it with backtest_preflight and submit again."
		}
	}
	return out
}

// researchTaskFailure returns the failure the caller may see, or nil for an internal one.
func researchTaskFailure(err error, stage, field string) *mcp.ToolError {
	var toolErr *mcp.ToolError
	if errors.As(err, &toolErr) {
		out := *toolErr
		return &out
	}
	var failure *fail.Error
	if errors.As(err, &failure) {
		if failure.Kind != fail.KindFailed && errors.As(WorkspaceError(failure), &toolErr) {
			toolErr.Reason = callerReason(toolErr.Reason)
			return toolErr
		}
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: field, Reason: "research task was not found"}
	}
	var httpErr *fiber.Error
	if errors.As(err, &httpErr) {
		out := &mcp.ToolError{Field: field, Stage: stage, Reason: callerReason(httpErr.Message)}
		switch httpErr.Code {
		case fiber.StatusBadRequest:
			out.Code, out.Stage = mcp.CodeInvalidArgument, "validation"
		case fiber.StatusForbidden:
			out.Code, out.Stage = mcp.CodeForbidden, "authorization"
		case fiber.StatusNotFound:
			out.Code, out.Stage = mcp.CodeNotFound, "lookup"
		case fiber.StatusConflict:
			out.Code, out.Stage = mcp.CodeConflict, "conflict"
		case fiber.StatusTooManyRequests:
			out.Code, out.Stage, out.Retryable, out.RetryAfterMS = mcp.CodeRateLimited, "rate_limit", true, 1000
		case fiber.StatusServiceUnavailable:
			out.Code, out.Retryable, out.RetryAfterMS = mcp.CodeUnavailable, true, 1000
		default:
			return nil
		}
		return out
	}
	invalid := func(reason string, details any) *mcp.ToolError {
		return &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "validation", Field: field,
			Reason: callerReason(reason), Details: details}
	}
	if issues := config.IssuesOf(err); len(issues) > 0 {
		// A rejected configuration is the caller's to fix, not an internal fault.
		parts := make([]string, len(issues))
		for i := range issues {
			issues[i].Message = callerReason(issues[i].Message)
			parts[i] = issues[i].Field + ": " + issues[i].Message
		}
		return invalid(strings.Join(parts, "; "), issues)
	}
	if param, ok := config.AsBadParamError(err); ok {
		return invalid(param.Error(), nil)
	}
	var banErr *errs.Error
	if errors.As(err, &banErr) && banErr != nil {
		switch mcp.CodeOfErrs(banErr) {
		case mcp.CodeInvalidArgument:
			return invalid(banErr.Message(), nil)
		case mcp.CodeNotFound:
			return &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Field: field, Reason: callerReason(banErr.Message())}
		}
		return nil
	}
	if errors.Is(err, config.ErrSecretPlaceholder) || strings.HasPrefix(err.Error(), "yaml: ") {
		return invalid(err.Error(), nil)
	}
	return nil
}

// absolutePath finds Unix and Windows paths that start a word; folder names may hold spaces.
var absolutePath = regexp.MustCompile(`(^|[\s'"(=\[])((?:[A-Za-z]:\\|/)(?:[^/\\\n:'"]+[/\\])+)`)

// callerReason is one bounded line of an error without credentials or the server's folders: a path keeps
// only its file name.
func callerReason(message string) string {
	return fail.Bounded(absolutePath.ReplaceAllString(config.RedactText(message), "$1"))
}

// BacktestDraftSubmitError hides the detail of a failed draft submission.
func BacktestDraftSubmitError(err error) error {
	var failure *fiber.Error
	if errors.As(err, &failure) && failure.Code < 500 {
		return fiber.NewError(failure.Code, "backtest draft failed validation")
	}
	return fiber.NewError(fiber.StatusBadRequest, "could not submit backtest draft")
}
