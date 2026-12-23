package safeguard

import (
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/scriptmcp"
	"github.com/gofiber/fiber/v2"
)

// scriptReadOps are the read-only script listings of the dashboard. A robot without a script engine has no
// scripts. State changes stay on the research side or behind operator approval.
func (h *Safeguard) ScriptReadOps() []op.Op {
	return scriptmcp.ReadOps(h, func(h *Safeguard) *scriptmcp.Env { return h.ScriptEnv() }, true)
}

func (h *Safeguard) RegScriptAPI(api fiber.Router) {
	op.Fiber(api, op.FiberOptions{Principal: h.AccountPrincipal}, append(append(h.ScriptReadOps(), h.ScriptPreAuthOps()...), h.RuleOps()...)...)
}
