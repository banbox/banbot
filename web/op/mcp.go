package op

import (
	"bytes"
	"context"
	"encoding/json"

	"github.com/banbox/banbot/web/mcp"
	utils2 "github.com/banbox/banexg/utils"
)

// MCP registers every operation on reg as a tool. The tool's input schema is the
// operation's reflected schema, and its arguments take the same decode and
// validation path as a REST request, so both report identical errors.
func MCP(reg *mcp.Registry, ops ...Op) {
	for _, o := range ops {
		meta := o.Meta()
		if meta.NoMCP {
			continue
		}
		limit := meta.MaxBytes
		if limit <= 0 {
			limit = DefaultMaxBytes
		}
		reg.RegisterTool(mcp.Tool{
			Name: meta.Name, Description: meta.Summary, InputSchema: o.InSchema(),
			Level: meta.Level, Exposure: meta.Exposure, Idempotent: meta.Idempotent,
		}, func(ctx context.Context, raw json.RawMessage, source *mcp.Source) (any, error) {
			ctx = context.WithValue(ctx, sourceKey{}, source)
			out, err := o.Call(ctx, func(dst any) error {
				if len(raw) == 0 {
					return nil
				}
				if first := bytes.TrimSpace(raw); len(first) > 0 && first[0] != '{' {
					return Invalid("arguments", "expected a JSON object")
				}
				return decodeJSON(bytes.NewReader(raw), dst)
			})
			if err != nil {
				return nil, err
			}
			if pass, ok := o.(interface{ passthrough() bool }); ok && pass.passthrough() {
				return out, nil
			}
			if c, ok := out.(Cursorer); ok && c.Next() != "" && source != nil {
				source.NextCursor = c.Next()
			}
			if t, ok := out.(TaskRef); ok && t.RefTaskID() > 0 && source != nil {
				id := t.RefTaskID()
				source.TaskID = &id
			}
			body, err := utils2.Marshal(out)
			if err != nil {
				return nil, &APIError{Code: mcp.CodeInternal, Stage: "result", Reason: "result is not serializable"}
			}
			if len(body) > limit {
				return nil, &APIError{Code: mcp.CodeInvalidArgument, Stage: "result", Reason: "result is too large; narrow the query or page"}
			}
			return json.RawMessage(body), nil
		})
	}
}

// Names lists the operations reachable through exposure, in the order given.
func Names(exposure Exposure, ops ...Op) []string {
	var names []string
	for _, o := range ops {
		if o.Meta().Exposure&exposure != 0 {
			names = append(names, o.Meta().Name)
		}
	}
	return names
}

// AnnotateSource lets a handler describe the data of an MCP result (task, window, timezone) in the
// result's source block. Over REST there is no source, so the call is a no-op.
func AnnotateSource(ctx context.Context, fn func(*mcp.Source)) {
	if source, _ := ctx.Value(sourceKey{}).(*mcp.Source); source != nil {
		fn(source)
	}
}

// IsMCP reports whether the call came through an MCP tool (its result has a source block).
func IsMCP(ctx context.Context) bool {
	source, _ := ctx.Value(sourceKey{}).(*mcp.Source)
	return source != nil
}
