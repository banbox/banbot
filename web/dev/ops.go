package dev

import (
	"context"
	"github.com/banbox/banbot/rtenv"
	"slices"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/web/base"
	"github.com/banbox/banbot/web/op"
)

// readOps are the read operations mounted under /api/dev.
func (s *DevServer) readOps() []op.Op {
	return slices.Concat(s.symbolOps(), s.dataOps(), s.editorOps())
}

// apiMounts lists every operation route of the dev server with its prefix; the OpenAPI document and the
// generated TypeScript types are built from it.
func (s *DevServer) apiMounts() []op.Mount {
	mounts := []op.Mount{{Prefix: "/api/dev", Ops: slices.Concat(s.readOps(), s.btOps(), s.scriptOps(), s.diagnosticOps(), strictOps(s.auditOps()), s.setupOps(), s.connectOps(), s.deployOps(), s.factorRESTOps())}}
	if s.Data != nil {
		mounts = append(mounts, op.Mount{Prefix: "/api/kline", Ops: base.KlineOps(s.Data)})
	}
	return mounts
}

// openAPIDoc is the OpenAPI 3.1 document of the dev operation routes, built once per server.
func (s *DevServer) openAPIDoc() []byte {
	info := op.DocInfo{Title: "BanBot Developer API", Version: "2.0.0"}
	if s.webBasic {
		info.Schemes = map[string]map[string]string{"basicAuth": op.BasicAuth()}
	}
	return op.Marshal(op.OpenAPI(info, s.apiMounts()...))
}

// OpMounts lists the operation routes the dev server can serve, with a runtime that holds no data yet.
// The OpenAPI document and the generated TypeScript types describe exactly these routes.
func OpMounts() []op.Mount {
	return (&DevServer{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{},
	}}).apiMounts()
}

// bind builds a dev operation from a handler that needs only the server's methods.
func bind[In, Out any](s *DevServer, meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return op.Operation[*DevServer, In, Out]{Meta: meta, Handle: func(ctx context.Context, _ *DevServer, in In) (Out, error) {
		return handle(ctx, in)
	}}.Bind(s)
}

// readMeta describes a UI read route that is not an MCP tool.
func readMeta(name, path, summary string) op.Meta {
	return op.Meta{Name: name, Path: path, Summary: summary, Level: op.Read, Idempotent: true, NoMCP: true}
}

// writeMeta describes a UI write route that is not an MCP tool.
func writeMeta(name, path, summary string, level op.Level) op.Meta {
	return op.Meta{Name: name, Method: "POST", Path: path, Summary: summary, Level: level, NoMCP: true}
}

// pure builds an operation that needs no server state.
func pure[In, Out any](meta op.Meta, handle func(ctx context.Context, in In) (Out, error)) op.Op {
	return op.Operation[struct{}, In, Out]{Meta: meta, Handle: func(ctx context.Context, _ struct{}, in In) (Out, error) {
		return handle(ctx, in)
	}}.Bind(struct{}{})
}

// routeMeta describes a REST route that is also an MCP tool: reads are idempotent GETs, writes POSTs.
func routeMeta(name, path, summary string, level op.Level) op.Meta {
	meta := op.Meta{Name: name, Path: path, Summary: summary, Level: level}
	if level == op.Read {
		meta.Idempotent = true
	} else {
		meta.Method = "POST"
	}
	return meta
}
