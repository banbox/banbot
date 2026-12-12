package mcp

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

// One table maps errs codes to the API code and HTTP status for every entry point.
func TestErrsCodeTable(t *testing.T) {
	for _, tc := range []struct {
		err    error
		code   string
		status int
	}{
		{errs.NewMsg(errs.CodeParamInvalid, "bad"), CodeInvalidArgument, http.StatusBadRequest},
		{errs.NewMsg(errs.CodeParamRequired, "bad"), CodeInvalidArgument, http.StatusBadRequest},
		{errs.NewMsg(errs.CodeNotSupport, "bad"), CodeInvalidArgument, http.StatusBadRequest},
		{errs.NewMsg(core.ErrBadConfig, "bad"), CodeInvalidArgument, http.StatusBadRequest},
		{errs.NewMsg(core.ErrInvalidTF, "bad"), CodeInvalidArgument, http.StatusBadRequest},
		{errs.NewMsg(errs.CodeDataNotFound, "none"), CodeNotFound, http.StatusNotFound},
		{errs.NewMsg(errs.CodeForbidden, "no"), CodeForbidden, http.StatusForbidden},
		{errs.NewMsg(errs.CodeUnauthorized, "no"), CodeUnauthorized, http.StatusUnauthorized},
		{errs.NewMsg(errs.CodeRateLimit, "slow"), CodeRateLimited, http.StatusTooManyRequests},
		{errs.NewMsg(errs.CodeDuplicateRequest, "dup"), CodeConflict, http.StatusConflict},
		{errs.NewMsg(errs.CodeTimeout, "late"), CodeUnavailable, http.StatusServiceUnavailable},
		{errs.NewMsg(errs.CodeRunTime, "boom"), CodeInternal, http.StatusInternalServerError},
		{fs.ErrNotExist, CodeNotFound, http.StatusNotFound},
		{context.DeadlineExceeded, CodeUnavailable, http.StatusServiceUnavailable},
		{errors.New("boom"), CodeInternal, http.StatusInternalServerError},
	} {
		for name, failure := range map[string]*ToolError{"http": Classify(tc.err), "mcp": normalizeError(tc.err)} {
			if failure.Code != tc.code || failure.HTTPStatus() != tc.status {
				t.Errorf("%s: %v classified as %s/%d, want %s/%d", name, tc.err, failure.Code, failure.HTTPStatus(), tc.code, tc.status)
			}
		}
	}
	// HTTP keeps the detail of an internal failure for the operator; MCP replies hide it.
	if got := Classify(errors.New("db password rejected")); got.Reason != "db password rejected" {
		t.Fatalf("HTTP reason = %q", got.Reason)
	}
	if got := normalizeError(errors.New("db password rejected")); got.Reason != "operation failed" {
		t.Fatalf("MCP reason = %q", got.Reason)
	}
	if got := (&ToolError{Code: CodeInvalidArgument, Status: http.StatusUnprocessableEntity}).HTTPStatus(); got != http.StatusUnprocessableEntity {
		t.Fatalf("explicit status ignored: %d", got)
	}
	for status, code := range map[int]string{401: CodeUnauthorized, 403: CodeForbidden, 404: CodeNotFound, 409: CodeConflict, 429: CodeRateLimited, 400: CodeInvalidArgument, 503: CodeUnavailable, 500: CodeInternal} {
		if got := CodeOfStatus(status); got != code {
			t.Errorf("status %d -> %s, want %s", status, got, code)
		}
	}
}

func TestRegistryExposure(t *testing.T) {
	r := NewRegistry("v", "UTC")
	noop := func(context.Context, json.RawMessage, *Source) (any, error) { return nil, nil }
	r.RegisterTool(Tool{Name: "a", Level: Read}, noop)
	r.RegisterTool(Tool{Name: "b", Level: Read, Exposure: ExposeLocal}, noop)
	if got := r.Exposed(ExposeRemote); len(got) != 1 || got[0] != "a" {
		t.Fatalf("remote exposure %v", got)
	}
	if missing := r.Expose(ExposeGateway, "b", "ghost"); len(missing) != 1 || missing[0] != "ghost" {
		t.Fatalf("missing = %v", missing)
	}
	if !r.IsExposed("b", ExposeGateway) || r.IsExposed("a", ExposeGateway) || r.IsExposed("ghost", ExposeGateway) {
		t.Fatal("gateway exposure bookkeeping is wrong")
	}
}
