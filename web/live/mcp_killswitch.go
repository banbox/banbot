package live

import (
	"context"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
)

type liveMCPKillState struct {
	On     bool   `json:"on"`
	Reason string `json:"reason,omitempty"`
	By     string `json:"by,omitempty"`
	AtMS   int64  `json:"at_ms,omitempty"`
	// ResetBy tells the Agent that only a human admin can reset the switch.
	ResetBy string `json:"reset_by"`
}

func killStateView() liveMCPKillState {
	st := core.KillSwitch()
	return liveMCPKillState{On: st.On, Reason: st.Reason, By: st.By, AtMS: st.AtMS, ResetBy: "human admin with password (dashboard)"}
}

// registerKillSwitchTools adds the Agent side of the kill switch: it may read it and trip it to protect itself,
// but there is deliberately no tool to reset it.
func (h *apiHandlers) registerKillSwitchTools(r *mcp.Registry) {
	mcp.Register(r, "get_kill_switch", "Read the kill switch. While on, every Agent write is refused; only a human admin can reset it", mcp.Read,
		func(ctx context.Context, _ liveMCPEmpty, _ *mcp.Source) (any, error) {
			if _, err := mcpIdentity(ctx); err != nil {
				return nil, err
			}
			return killStateView(), nil
		})
	mcp.Register(r, "trip_kill_switch", "Stop all Agent writes immediately for self protection (for example after unexpected results). It cannot be undone by an Agent", mcp.Operate,
		func(ctx context.Context, args struct {
			Reason string `json:"reason" jsonschema:"Short reason shown to the human operator"`
		}, _ *mcp.Source) (any, error) {
			identity, err := mcpIdentity(ctx)
			if err != nil {
				return nil, err
			}
			reason := cleanKillReason(args.Reason)
			if reason == "" {
				return nil, liveToolError("validation", "reason", "provide a short reason")
			}
			h.tripKillSwitch(reason, identity.actor, identity.account)
			return killStateView(), nil
		})
}
