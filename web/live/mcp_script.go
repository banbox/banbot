package live

import (
	"context"

	"github.com/banbox/banbot/control"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
)

// registerMCPScripts exposes the script tools only when the host installed a
// script environment before the registry was built, so nodes without the
// script engine do not advertise tools that could only report unavailable.
func (h *apiHandlers) registerMCPScripts(r *mcp.Registry) {
	if scriptmcp.LiveEnv() == nil {
		return
	}
	scriptmcp.Register(r, h.scriptEnv)
	h.registerScriptPreAuthTools(r)
}

// scriptEnv binds this handler's identity and environment flags onto the
// store, registry and providers installed with scriptmcp.SetLiveEnv. Without
// an installed template the script tools report unavailable. Confirmation-
// required operations become pending script approvals that only a human
// administrator can decide (POST /script_approvals/:id/approve, password);
// trade on a real account additionally needs a human-created pre-authorization
// rule (see script_preauth_api.go).
func (h *apiHandlers) scriptEnv() *scriptmcp.Env {
	template := scriptmcp.LiveEnv()
	if template == nil {
		return nil
	}
	h.lazyMu.Lock()
	defer h.lazyMu.Unlock()
	if env := h.scriptEnvCache; env != nil && env.Store == template.Store && env.Registry == template.Registry {
		return env
	}
	env := template.Derive()
	env.Kind = "live"
	dry := h.approvalDryRun()
	env.DryRunEnv, env.LiveAccount = dry, func(context.Context) bool { return !h.approvalDryRun() }
	env.Approver = liveScriptApprover{h}
	env.Account = func(ctx context.Context) string {
		if identity, err := mcpIdentity(ctx); err == nil {
			return identity.Account
		}
		return ""
	}
	env.PreAuth = func(account, name, hash string) ([]string, string) {
		g := control.ScriptPreAuthOf(h.deps.Trading)
		if g == nil || account == "" || g.Paused() != "" {
			return nil, ""
		}
		return g.ScriptPreAuthSummary(account, name, hash)
	}
	env.Principal = func(ctx context.Context) (string, error) {
		identity, err := mcpIdentity(ctx)
		if err != nil {
			return "", err
		}
		return identity.Account + "/" + identity.User, nil
	}
	h.scriptEnvCache = env
	return env
}
