package devapi

import (
	"context"

	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// McpToolMaxBytes bounds one research tool result.
const McpToolMaxBytes = 8 << 20

// Bind builds a dev operation from a handler that needs only the server's methods.
func Bind[In, Out any](_ any, meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return Pure(meta, handle)
}

// Pure builds an operation that needs no server state.
func Pure[In, Out any](meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return op.Operation[struct{}, In, Out]{Meta: meta, Handle: func(ctx context.Context, _ struct{}, in In) (Out, error) {
		return handle(ctx, in)
	}}.Bind(struct{}{})
}

// WsBind defines an operation on s whose handler returns workspace errors; they are mapped to API errors.
func WsBind[S, In, Out any](s S, meta op.Meta, handle func(context.Context, S, In) (Out, error)) op.Op {
	return op.Operation[S, In, Out]{Meta: meta, Handle: func(ctx context.Context, s S, in In) (Out, error) {
		out, err := handle(ctx, s, in)
		return out, WorkspaceError(err)
	}}.Bind(s)
}

// ReadMeta describes a UI read route that is not an MCP tool.
func ReadMeta(name, path, summary string) op.Meta {
	return op.Meta{Name: name, Path: path, Summary: summary, Level: op.Read, Idempotent: true, NoMCP: true}
}

// WriteMeta describes a UI write route that is not an MCP tool.
func WriteMeta(name, path, summary string, level op.Level) op.Meta {
	return op.Meta{Name: name, Method: "POST", Path: path, Summary: summary, Level: level, NoMCP: true}
}

// RouteMeta describes a REST route that is also an MCP tool: reads are idempotent GETs, writes POSTs.
func RouteMeta(name, path, summary string, level op.Level) op.Meta {
	meta := op.Meta{Name: name, Path: path, Summary: summary, Level: level}
	if level == op.Read {
		meta.Idempotent = true
	} else {
		meta.Method = "POST"
	}
	return meta
}

// McpMeta describes a research MCP tool. Read tools are idempotent; so are the keyed write tools.
func McpMeta(name, summary string, level op.Level) op.Meta {
	return op.Meta{Name: name, Summary: summary, Level: level, Idempotent: true, MaxBytes: McpToolMaxBytes}
}

// MountOps mounts the backtest, optimisation and task center operations under the dev API group with their
// same-origin and JSON guards.
func MountOps(api fiber.Router, ops []op.Op) {
	var plain, guarded, jsonOnly []op.Op
	for _, o := range ops {
		switch name := o.Meta().Name; name {
		case "cancel_task", "cancel_backtest", "cancel_optimize":
			jsonOnly = append(jsonOnly, o)
		case "rerun_backtest_ui", "bt_data_draft", "get_opt_trial_draft":
			guarded = append(guarded, o)
		default:
			plain = append(plain, o)
		}
	}
	owner := op.FiberOptions{Principal: base.OwnerPrincipal}
	op.Fiber(api, owner, plain...)
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{base.SameOriginGuard}}, guarded...)
	op.Fiber(api, op.FiberOptions{Principal: base.OwnerPrincipal, Before: []fiber.Handler{base.SameOriginGuard, base.JSONOnly}}, jsonOnly...)
}
