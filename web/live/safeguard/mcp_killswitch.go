package safeguard

import (
	"context"
	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/web/live/access"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

// killStateOut is the kill switch as an Agent sees it.
type killStateOut struct {
	On     bool   `json:"on"`
	Reason string `json:"reason,omitempty"`
	By     string `json:"by,omitempty"`
	AtMS   int64  `json:"at_ms,omitempty"`
	// ResetBy tells the Agent that only a human admin can reset the switch.
	ResetBy string `json:"reset_by"`
}

func (h *Safeguard) killStateView() killStateOut {
	st := h.Deps.Kill.State()
	return killStateOut{On: st.On, Reason: st.Reason, By: st.By, AtMS: st.AtMS, ResetBy: "human admin with password (dashboard)"}
}

// registerKillSwitchTools adds the Agent side of the kill switch: it may read it and trip it to protect itself,
// but there is deliberately no tool to reset it. trip_kill_switch is forwarded by the fleet gateway.
func (h *Safeguard) RegisterKillSwitchTools(r *mcp.Registry) {
	op.MCP(r, []op.Op{
		common.AccountOp(h.Core, op.Meta{Name: "get_kill_switch", Level: op.Read, Idempotent: true,
			Summary: "Read the kill switch. While on, every Agent write is refused; only a human admin can reset it"},
			func(context.Context, string, struct{}) (killStateOut, error) { return h.killStateView(), nil }),
		common.AccountOp(h.Core, op.Meta{Name: "trip_kill_switch", Level: op.Operate, Exposure: op.ExposeLocal | op.ExposeRemote | op.ExposeGatewayWrite,
			Summary: "Stop all Agent writes immediately for self protection (for example after unexpected results). It cannot be undone by an Agent"},
			func(ctx context.Context, account string, in tripKillIn) (killStateOut, error) {
				p, err := access.McpIdentity(ctx)
				if err != nil {
					return killStateOut{}, err
				}
				reason := cleanKillReason(in.Reason)
				if reason == "" {
					return killStateOut{}, op.Invalid("reason", "provide a short reason")
				}
				h.tripKillSwitch(control.RemoteSourceMCP, reason, p.Actor, account)
				return h.killStateView(), nil
			}),
	}...)
}

type tripKillIn struct {
	Reason string `json:"reason" validate:"required" jsonschema:"Short reason shown to the human operator"`
}
