package dev

import (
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
	mounts := []op.Mount{{Prefix: "/api/dev", Ops: slices.Concat(s.readOps(), s.btOps(), s.scriptReadOps(), s.diagnosticOps(), strictOps(s.auditOps()), s.setupOps(), s.connectOps(), s.deployOps(), s.factorRESTOps())}}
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
