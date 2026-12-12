package scriptmcp

import (
	"context"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// DataOut is the {"data": ...} envelope the script page reads.
type DataOut struct {
	Data any `json:"data"`
}

type nameIn struct {
	Name string `json:"name,omitempty" query:"name"`
}

type getIn struct {
	Name    string `json:"name,omitempty" query:"name"`
	Version int    `json:"version,omitempty" query:"version"`
}

type runsIn struct {
	Name   string `json:"name,omitempty" query:"name"`
	Limit  int    `json:"limit,omitempty" query:"limit"`
	Before int64  `json:"before,omitempty" query:"before"`
}

// ReadOps are the script page's read routes (list, history, runs, get) under /script, shared by the
// dev and live servers. The signed-in user is the caller; env finds the script engine of deps. A server
// without an engine answers 503 when emptyWhenMissing is false; when true, the listings (list, runs)
// are empty and the other reads are not found, as a robot without scripts has none.
func ReadOps[D any](deps D, env func(D) *Env, emptyWhenMissing bool) []op.Op {
	read := func(listing bool, fn func(ctx context.Context, e *Env) (any, error)) func(context.Context, D, struct{}) (DataOut, error) {
		return func(ctx context.Context, d D, _ struct{}) (DataOut, error) {
			e := env(d)
			if e == nil {
				switch {
				case !emptyWhenMissing:
					return DataOut{}, &mcp.ToolError{Code: mcp.CodeUnavailable, Stage: "execution", Reason: "the script engine is not configured"}
				case listing:
					return DataOut{Data: []any{}}, nil
				}
				return DataOut{}, &mcp.ToolError{Code: mcp.CodeNotFound, Stage: "lookup", Reason: "Not Found"}
			}
			data, err := fn(ctx, e)
			return DataOut{Data: data}, err
		}
	}
	meta := func(name, summary, path string) op.Meta {
		return op.Meta{Name: name, Summary: summary, Path: path, Level: op.Read, Idempotent: true}
	}
	return []op.Op{
		op.Operation[D, struct{}, DataOut]{Meta: meta("script_api_list", "List scripts with their latest version and active state", "/script/list"),
			Handle: read(true, func(ctx context.Context, e *Env) (any, error) { return e.APIList(ctx) })}.Bind(deps),
		op.Operation[D, nameIn, DataOut]{Meta: meta("script_api_history", "List the versions of one script", "/script/history"),
			Handle: func(ctx context.Context, d D, in nameIn) (DataOut, error) {
				return read(false, func(ctx context.Context, e *Env) (any, error) { return e.APIHistory(ctx, in.Name) })(ctx, d, struct{}{})
			}}.Bind(deps),
		op.Operation[D, runsIn, DataOut]{Meta: meta("script_api_runs", "List recent runs of scripts", "/script/runs"),
			Handle: func(ctx context.Context, d D, in runsIn) (DataOut, error) {
				return read(true, func(_ context.Context, e *Env) (any, error) {
					runs, _ := e.APIRuns(in.Name, in.Limit, in.Before)
					return runs, nil
				})(ctx, d, struct{}{})
			}}.Bind(deps),
		op.Operation[D, getIn, DataOut]{Meta: meta("script_api_get", "Read one stored script version", "/script/get"),
			Handle: func(ctx context.Context, d D, in getIn) (DataOut, error) {
				return read(false, func(ctx context.Context, e *Env) (any, error) { return e.APIGet(ctx, in.Name, in.Version) })(ctx, d, struct{}{})
			}}.Bind(deps),
	}
}
