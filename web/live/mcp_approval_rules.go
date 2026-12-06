package live

import "github.com/banbox/banbot/web/mcp"

// registerMCPApprovalRules exposes the read-only approval limits so the Agent can restate them to the user.
func (h *apiHandlers) registerMCPApprovalRules(r *mcp.Registry) {
	registerLiveRead(r, "list_approval_rules",
		"List the approval rules (limits, validity window, reduce-only, daily and window usage) that apply to the selected account",
		liveAccountRead(func(account string) (any, error) {
			return map[string]any{"data": h.approvalRulesView(account)}, nil
		}))
}
