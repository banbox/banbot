package common

import (
	"context"
	"errors"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/fail"
)

// workspaceError maps the error of a workspace package to the shared API error. An explicit status is kept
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

// wsBind defines an operation on s whose handler returns workspace errors; they are mapped to API errors.
func WsBind[S, In, Out any](s S, meta op.Meta, handle func(context.Context, S, In) (Out, error)) op.Op {
	return op.Operation[S, In, Out]{Meta: meta, Handle: func(ctx context.Context, s S, in In) (Out, error) {
		out, err := handle(ctx, s, in)
		return out, WorkspaceError(err)
	}}.Bind(s)
}
