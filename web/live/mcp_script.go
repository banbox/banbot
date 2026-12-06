package live

import (
	"context"
	"sync"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
)

var liveScriptEnvs sync.Map // *apiHandlers -> *scriptmcp.Env

// registerMCPScripts exposes the script tools only when the host installed a
// script environment before the registry was built, so nodes without the
// script engine do not advertise tools that could only report unavailable.
func (h *apiHandlers) registerMCPScripts(r *mcp.Registry) {
	if scriptmcp.LiveEnv() == nil {
		return
	}
	scriptmcp.Register(r, h.scriptEnv)
}

// scriptEnv binds this handler's identity and environment flags onto the
// store, registry and providers installed with scriptmcp.SetLiveEnv. Without
// an installed template the script tools report unavailable. Operator
// approval for script operations is not wired here: confirmation-required
// activations are reported unavailable instead of being approved implicitly.
func (h *apiHandlers) scriptEnv() *scriptmcp.Env {
	template := scriptmcp.LiveEnv()
	if template == nil {
		return nil
	}
	if cached, ok := liveScriptEnvs.Load(h); ok {
		if env := cached.(*scriptmcp.Env); env.Store == template.Store && env.Registry == template.Registry {
			return env
		}
	}
	env := template.Derive()
	env.Kind = "live"
	dry := h.approvalDryRun()
	env.DryRunEnv, env.LiveAccount = dry, func(context.Context) bool { return !h.approvalDryRun() }
	env.Principal = func(ctx context.Context) (string, error) {
		identity, err := mcpIdentity(ctx)
		if err != nil {
			return "", err
		}
		return identity.account + "/" + identity.user, nil
	}
	liveScriptEnvs.Store(h, env)
	return env
}
