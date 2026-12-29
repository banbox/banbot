package op

import (
	"errors"
	"strconv"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/fail"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

// ErrorBody is the JSON error envelope of every HTTP entry: {"error":{code,field,message}}.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail is the payload of ErrorBody.
type ErrorDetail struct {
	Code    string `json:"code"`
	Field   string `json:"field,omitempty"`
	Message string `json:"message"`
	// Details carries structured context of the failure (for example the form fields at fault).
	Details any `json:"details,omitempty"`
}

// Failure converts any error to the status and API error the entry replies with.
// Transport errors (*fiber.Error) keep their status; business errors use the
// mcp.Classify table, the same one MCP replies use.
func Failure(err error) (int, *APIError) {
	var fe *fiber.Error
	var failure *APIError
	switch {
	case errors.As(err, &failure):
		failure = mcp.Classify(err)
	case errors.As(err, &fe):
		failure = &APIError{Code: mcp.CodeOfStatus(fe.Code), Stage: "request", Reason: fe.Message, Status: fe.Code}
	default:
		failure = mcp.Classify(err)
	}
	// errs errors carry their call stack in Error(): it is for the log, not for the page
	failure.Reason = fail.StripStack(failure.Reason)
	return failure.HTTPStatus(), failure
}

// ErrHandler is the fiber.Config ErrorHandler of the dev and live servers.
func ErrHandler(c *fiber.Ctx, err error) error {
	status, failure := Failure(err)
	fields := []zap.Field{zap.String("m", c.Method()), zap.String("url", c.OriginalURL()), zap.Error(err)}
	if status >= fiber.StatusInternalServerError {
		log.Warn("server error", fields...)
	} else {
		log.Info("req fail", fields...)
	}
	if failure.RetryAfterMS > 0 {
		c.Set(fiber.HeaderRetryAfter, strconv.FormatInt((failure.RetryAfterMS+999)/1000, 10))
	}
	return c.Status(status).JSON(ErrorBody{Error: ErrorDetail{Code: failure.Code, Field: failure.Field, Message: failure.Reason, Details: failure.Details}})
}
