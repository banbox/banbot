package common

import (
	"context"

	"github.com/banbox/banbot/web/op"
)

// bind builds a dev operation from a handler that needs only the server's methods.
func Bind[In, Out any](_ any, meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return Pure(meta, handle)
}

// readMeta describes a UI read route that is not an MCP tool.
func ReadMeta(name, path, summary string) op.Meta {
	return op.Meta{Name: name, Path: path, Summary: summary, Level: op.Read, Idempotent: true, NoMCP: true}
}

// writeMeta describes a UI write route that is not an MCP tool.
func WriteMeta(name, path, summary string, level op.Level) op.Meta {
	return op.Meta{Name: name, Method: "POST", Path: path, Summary: summary, Level: level, NoMCP: true}
}

// pure builds an operation that needs no server state.
func Pure[In, Out any](meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return op.Operation[struct{}, In, Out]{Meta: meta, Handle: func(ctx context.Context, _ struct{}, in In) (Out, error) {
		return handle(ctx, in)
	}}.Bind(struct{}{})
}

// routeMeta describes a REST route that is also an MCP tool: reads are idempotent GETs, writes POSTs.
func RouteMeta(name, path, summary string, level op.Level) op.Meta {
	meta := op.Meta{Name: name, Path: path, Summary: summary, Level: level}
	if level == op.Read {
		meta.Idempotent = true
	} else {
		meta.Method = "POST"
	}
	return meta
}
