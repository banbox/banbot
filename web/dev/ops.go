package dev

import (
	"slices"

	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/base"
	ddata "github.com/banbox/banbot/web/dev/data"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/httpguard"
)

// readOps are the read operations mounted under /api/dev.
func (s *DevServer) readOps() []op.Op {
	return slices.Concat(s.data.SymbolOps(), s.data.DataOps(), s.editor.EditorOps())
}

// apiMounts lists every operation route of the dev server with its prefix; the OpenAPI document and the
// generated TypeScript types are built from it.
func (s *DevServer) apiMounts() []op.Mount {
	mounts := []op.Mount{{Prefix: "/api/dev", Ops: slices.Concat(s.readOps(), s.btOps(), s.editor.ScriptOps(), s.data.DiagnosticOps(), httpguard.Ops(s.data.AuditOps()), s.deploy.SetupOps(), s.deploy.ConnectOps(), s.deploy.DeployOps(), s.research.FactorRESTOps())}}
	if s.Data != nil {
		mounts = append(mounts, op.Mount{Prefix: "/api/kline", Ops: base.KlineOps(s.Data)})
	}
	return mounts
}

// openAPIDoc is the OpenAPI 3.1 document of the dev operation routes, built once per server.
func (s *DevServer) openAPIDoc() []byte {
	info := op.DocInfo{Title: "BanBot Developer API", Version: "2.0.0"}
	if s.WebBasic {
		info.Schemes = map[string]map[string]string{"basicAuth": op.BasicAuth()}
	}
	return op.Marshal(op.OpenAPI(info, s.apiMounts()...))
}

// OpMounts lists the operation routes the dev server can serve, with a runtime that holds no data yet.
// The OpenAPI document and the generated TypeScript types describe exactly these routes.
func OpMounts() []op.Mount { return NewEmptyServer().apiMounts() }

// NewEmptyServer composes a dev server over an empty runtime: it declares every route and tool but serves no
// data. The route and tool declarations (OpenAPI, TypeScript, MCP tool list) are read from it.
func NewEmptyServer() *DevServer {
	return newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{},
	}})
}
