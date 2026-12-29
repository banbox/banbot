package safeguard

import (
	"context"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/scriptreg"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/scriptmcp"
)

// registerMCPScripts exposes the script tools only when the host installed a
// script environment before the registry was built, so nodes without the
// script engine do not advertise tools that could only report unavailable.
func (h *Safeguard) RegisterMCPScripts(r *mcp.Registry) {
	if scriptmcp.LiveEnvOf(h.Deps.Trading) == nil {
		return
	}
	scriptmcp.Register(r, h.ScriptEnv)
	h.registerScriptPreAuthTools(r)
}

// scriptEnv binds this handler's identity and environment flags onto the
// store, registry and providers bound with scriptmcp.BindLiveEnv. Without
// an installed template the script tools report unavailable. Confirmation-
// required operations become pending script approvals that only a human
// administrator can decide (POST /script_approvals/:id/approve, password);
// trade on a real account additionally needs a human-created pre-authorization
// rule (see script_preauth_api.go).
func (h *Safeguard) ScriptEnv() *scriptmcp.Env {
	template := scriptmcp.LiveEnvOf(h.Deps.Trading)
	if template == nil {
		return nil
	}
	h.LazyMu.Lock()
	defer h.LazyMu.Unlock()
	if env := h.ScriptEnvCache; env != nil && env.Store == template.Store {
		if reg, ok := env.Registry.(scriptreg.Registry); ok && reg.Registry == template.Registry {
			return env
		}
	}
	env := template.Derive()
	env.Kind = "live"
	env.Registry = scriptreg.Registry{Registry: template.Registry, Remote: h.Remote, DefaultAccount: h.Deps.DefaultAccount, Kill: h.Deps.Kill}
	dry := h.ApprovalDryRun()
	env.DryRunEnv, env.LiveAccount = dry, func(context.Context) bool { return !h.ApprovalDryRun() }
	env.Approver = liveScriptApprover{h}
	env.Gate = h.gateScriptChange
	env.Account = func(ctx context.Context) string {
		if identity, err := access.McpIdentity(ctx); err == nil {
			return identity.Account
		}
		return ""
	}
	env.PreAuth = func(account, name, hash string) ([]string, string) {
		g := control.ScriptPreAuthOf(h.Deps.Trading)
		if g == nil || account == "" || g.Paused() != "" {
			return nil, ""
		}
		return g.ScriptPreAuthSummary(account, name, hash)
	}
	env.Principal = func(ctx context.Context) (string, error) {
		identity, err := access.McpIdentity(ctx)
		if err != nil {
			return "", err
		}
		return identity.Account + "/" + identity.User, nil
	}
	h.ScriptEnvCache = env
	return env
}
