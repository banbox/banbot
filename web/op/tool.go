package op

import (
	"context"

	"github.com/banbox/banbot/web/mcp"
)

type sourceKey struct{}

// SourceFrom returns the MCP result source of the running tool call, so a handler can report the
// task it concerns or a continuation cursor. Outside MCP (REST) it returns a throwaway value.
func SourceFrom(ctx context.Context) *mcp.Source {
	if s, ok := ctx.Value(sourceKey{}).(*mcp.Source); ok && s != nil {
		return s
	}
	return &mcp.Source{}
}

// toolMaxBytes bounds the result of a tool registered with RegisterTool.
const toolMaxBytes = 8 << 20

type toolOp struct{ Op }

// passthrough makes the MCP adapter return the handler's value itself (no JSON round trip), the
// shape every tool registered before the operation layer produced.
func (toolOp) passthrough() bool { return true }

// Tool defines an MCP-only operation whose handler already shapes its own result and reports the
// result source (task, next cursor) itself. Its input schema, strict argument decoding, `validate`
// tags and level come from the operation layer like every other operation.
func Tool[In any](meta Meta, handle func(ctx context.Context, in In, source *mcp.Source) (any, error)) Op {
	meta.Path = ""
	if meta.MaxBytes == 0 {
		meta.MaxBytes = toolMaxBytes
	}
	return toolOp{Operation[struct{}, In, any]{Meta: meta, Handle: func(ctx context.Context, _ struct{}, in In) (any, error) {
		return handle(ctx, in, SourceFrom(ctx))
	}}.Bind(struct{}{})}
}

// RegisterTool registers an MCP-only operation on reg; it has the signature of mcp.Register.
func RegisterTool[In any](reg *mcp.Registry, name, summary string, level mcp.Level,
	handle func(ctx context.Context, in In, source *mcp.Source) (any, error)) {
	MCP(reg, Tool(Meta{Name: name, Summary: summary, Level: level}, handle))
}
