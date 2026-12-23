package entry

import (
	"context"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/scriptmcp"
)

// signalRegistry is the live script registry of the MCP and approval paths. The shared registry only swaps the
// active version; a signal script runs when the runtime's signal runner holds its triggers and account, so its
// activation and disabling go through that runner.
type signalRegistry struct {
	scriptmcp.Registry
	signal control.RemoteScriptController
}

func (r *signalRegistry) Activate(ctx context.Context, v scriptmcp.Version, act scriptmcp.Activation) error {
	if v.Slot == script.SlotSignal {
		// only reached after the confirmation policy passed, so the activation counts as confirmed
		if _, err := r.signal.Activate(control.RemoteScript{
			ID: v.Name, Hash: v.Hash, Pairs: act.Symbols, TimeFrames: act.Timeframes, Cron: act.Cron,
			Carrier: act.Carrier, MaxCost: act.MaxCost,
		}, act.Account, "mcp", true); err != nil {
			return err
		}
	}
	return r.Registry.Activate(ctx, v, act)
}

func (r *signalRegistry) Disable(ctx context.Context, name string) error {
	if _, running := r.signal.Info(name); running {
		if err := r.signal.Disable(name); err != nil {
			return err
		}
	}
	return r.Registry.Disable(ctx, name)
}
