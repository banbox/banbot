package mcp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"github.com/gofiber/fiber/v2"
)

// BridgeMaxBytes bounds the response an in-process REST call may return to a
// tool. Larger payloads must be narrowed by the caller.
const BridgeMaxBytes = 512 << 10

// FiberCall describes one in-process invocation of a REST handler. Tools reuse
// the handler behind the Web UI route instead of duplicating its logic. The
// caller is responsible for authorization: the handler runs without the route
// middleware, with the supplied headers and locals only.
type FiberCall struct {
	Method string
	Query  url.Values
	Body   any
	Header map[string]string
	Locals map[any]any
	// Max bounds the response size. Zero means BridgeMaxBytes.
	Max int
}

// CallFiber runs handler in a private Fiber app and decodes its JSON output.
// Failures become *ToolError values with a code derived from the HTTP status.
func CallFiber(ctx context.Context, handler fiber.Handler, call FiberCall) (any, error) {
	max := call.Max
	if max <= 0 {
		max = BridgeMaxBytes
	}
	app := fiber.New(fiber.Config{
		DisableStartupMessage: true, DisableKeepalive: true,
		ErrorHandler: func(c *fiber.Ctx, err error) error {
			status, msg := fiber.StatusInternalServerError, "request failed"
			var fe *fiber.Error
			if errors.As(err, &fe) {
				status, msg = fe.Code, fe.Message
			} else if err != nil {
				msg = err.Error()
			}
			return c.Status(status).JSON(fiber.Map{"error": msg})
		},
	})
	app.All("/", func(c *fiber.Ctx) error {
		c.SetUserContext(ctx)
		for k, v := range call.Locals {
			c.Locals(k, v)
		}
		return handler(c)
	})
	method := call.Method
	if method == "" {
		method = http.MethodGet
	}
	target := "http://bridge.invalid/"
	if len(call.Query) > 0 {
		target += "?" + call.Query.Encode()
	}
	var body io.Reader
	if call.Body != nil {
		raw, err := json.Marshal(call.Body)
		if err != nil {
			return nil, &ToolError{Code: CodeInvalidArgument, Stage: "validation", Reason: "request body is not serializable"}
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, err
	}
	if call.Body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, v := range call.Header {
		req.Header.Set(k, v)
	}
	resp, err := app.Test(req, -1)
	if err != nil {
		return nil, &ToolError{Code: CodeUnavailable, Stage: "execution", Reason: "handler could not run"}
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, int64(max)+1))
	if err != nil {
		return nil, &ToolError{Code: CodeUnavailable, Stage: "execution", Reason: "handler output unavailable"}
	}
	if resp.StatusCode >= 400 {
		return nil, bridgeStatusError(resp.StatusCode, raw)
	}
	if len(raw) > max {
		return nil, &ToolError{Code: CodeInvalidArgument, Stage: "result", Reason: "result is too large; narrow the query or page"}
	}
	if len(bytes.TrimSpace(raw)) == 0 {
		return map[string]any{"ok": true}, nil
	}
	var data any
	if err := json.Unmarshal(raw, &data); err != nil {
		return nil, &ToolError{Code: CodeUnavailable, Stage: "result", Reason: "handler did not return JSON"}
	}
	return data, nil
}

func bridgeStatusError(status int, raw []byte) *ToolError {
	msg := ""
	var obj map[string]any
	if json.Unmarshal(raw, &obj) == nil {
		for _, key := range []string{"error", "msg", "message"} {
			if v, ok := obj[key].(string); ok && v != "" {
				msg = v
				break
			}
		}
	}
	if msg == "" {
		msg = strings.TrimSpace(string(raw))
	}
	line, _, _ := strings.Cut(msg, "\n")
	if r := []rune(line); len(r) > 240 {
		line = string(r[:240])
	}
	if line == "" {
		line = http.StatusText(status)
	}
	failure := &ToolError{Stage: "request", Reason: line}
	switch status {
	case http.StatusBadRequest, http.StatusUnprocessableEntity:
		failure.Code, failure.Stage = CodeInvalidArgument, "validation"
	case http.StatusUnauthorized, http.StatusForbidden:
		failure.Code, failure.Stage = CodeForbidden, "authorization"
	case http.StatusNotFound:
		failure.Code, failure.Stage = CodeNotFound, "lookup"
	case http.StatusConflict:
		failure.Code, failure.Stage = CodeConflict, "conflict"
	case http.StatusTooManyRequests:
		failure.Code, failure.Stage, failure.Retryable, failure.RetryAfterMS = CodeRateLimited, "rate_limit", true, 1000
	default:
		failure.Code = CodeUnavailable
	}
	return failure
}

// QueryFromArgs converts a JSON-serializable argument struct into query
// parameters. Scalars become single values and arrays repeat the key. Keys in
// skip are omitted; null and empty values are dropped.
func QueryFromArgs(args any, rename map[string]string, skip ...string) url.Values {
	raw, err := json.Marshal(args)
	if err != nil {
		return nil
	}
	var fields map[string]any
	if json.Unmarshal(raw, &fields) != nil {
		return nil
	}
	query := url.Values{}
	drop := make(map[string]bool, len(skip))
	for _, key := range skip {
		drop[key] = true
	}
	for key, value := range fields {
		if drop[key] || value == nil {
			continue
		}
		if name, ok := rename[key]; ok {
			key = name
		}
		switch v := value.(type) {
		case string:
			if v != "" {
				query.Set(key, v)
			}
		case bool:
			if v {
				query.Set(key, "true")
			}
		case float64:
			query.Set(key, formatFloat(v))
		case []any:
			for _, item := range v {
				if s, ok := item.(string); ok {
					query.Add(key, s)
				} else if f, ok := item.(float64); ok {
					query.Add(key, formatFloat(f))
				}
			}
		}
	}
	return query
}

func formatFloat(v float64) string { return strconv.FormatFloat(v, 'f', -1, 64) }
