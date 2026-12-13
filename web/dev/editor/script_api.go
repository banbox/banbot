package editor

import (
	"slices"

	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/scriptmcp"
)

// ScriptOps are the script management page's routes under /api/dev/script. They share the MCP implementation
// in web/scriptmcp; the signed-in user is the confirming human.
func (s *Handlers) ScriptOps() []op.Op {
	env := func(s *Handlers) *scriptmcp.Env { return s.scriptEnv() }
	return slices.Concat(scriptmcp.ReadOps(s, env, false), scriptmcp.WriteOps(s, env))
}
