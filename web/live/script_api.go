package live

import (
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/gofiber/fiber/v2"
)

// scriptReadOps are the read-only script listings of the dashboard. A robot without a script engine has no
// scripts. State changes stay on the research side or behind operator approval.
func (h *apiHandlers) scriptReadOps() []op.Op {
	return scriptmcp.ReadOps(h, func(h *apiHandlers) *scriptmcp.Env { return h.scriptEnv() }, true)
}

func (h *apiHandlers) regScriptAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: h.accountPrincipal}, append(h.scriptReadOps(), h.scriptPreAuthOps()...)...)
}
