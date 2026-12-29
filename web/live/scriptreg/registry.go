// Package scriptreg is the script registry of a live node.
package scriptreg

import (
	"context"
	"errors"
	"strconv"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/scriptmcp"
)

// Registry is the script registry of a live node. Changing the active version of a signal script must
// reach the account's signal runner, which also holds the run configuration (symbols, timeframes, carrier, cost
// cap): those changes go through the remote command service, so they are checked and audited there. Other slots
// only need the registry.
type Registry struct {
	scriptmcp.Registry
	Remote         *control.RemoteCommandService
	DefaultAccount string
	Kill           *core.KillSwitch
}

func (r Registry) signalInfo(name string) (control.RemoteScriptInfo, bool) {
	ctl := r.Remote.ScriptController()
	if ctl == nil {
		return control.RemoteScriptInfo{}, false
	}
	return ctl.Info(name)
}

// overlay replaces the trigger scope with the one the runner actually runs.
func (r Registry) overlay(a scriptmcp.Active) scriptmcp.Active {
	if a.Slot == script.SlotSignal {
		if info, ok := r.signalInfo(a.Name); ok {
			a.Symbols, a.Timeframes, a.Cron = info.Pairs, info.TimeFrames, info.Cron
			a.TickMS, a.OrderEvents = info.TickMS, info.OrderEvents
		}
	}
	return a
}

func (r Registry) Active(name string) (scriptmcp.Active, bool) {
	a, ok := r.Registry.Active(name)
	return r.overlay(a), ok
}

func (r Registry) ActiveAll() []scriptmcp.Active {
	all := r.Registry.ActiveAll()
	for i := range all {
		all[i] = r.overlay(all[i])
	}
	return all
}

func (r Registry) command(action, account string, sc control.RemoteScript) error {
	if account == "" {
		account = r.DefaultAccount
	}
	// the confirmation policy of the script tools has already run (operator approval where it is required)
	_, err := r.Remote.Run(control.RemoteCommand{Source: control.RemoteSourceWeb, Actor: "script_tools",
		Account: account, Action: action, Script: &sc, Confirmed: true,
		Idempotency: action + ":" + sc.ID + ":" + strconv.FormatInt(r.Remote.Now().UnixNano(), 10)})
	if err != nil {
		return err
	}
	return nil
}

func (r Registry) start(v scriptmcp.Version, account string, sc control.RemoteScript) error {
	// the command is sent on behalf of an agent, so a tripped kill switch stops it
	if err := control.CheckKillSwitch(r.Kill, control.RemoteSourceMCP); err != nil {
		return err
	}
	sc.ID, sc.Hash, sc.Capabilities = v.Name, v.Hash, nil // nil: what meta declares
	return r.command(control.RemoteActionScriptActivate, account, sc)
}

func (r Registry) Activate(ctx context.Context, v scriptmcp.Version, act scriptmcp.Activation) error {
	if v.Slot != script.SlotSignal {
		return r.Registry.Activate(ctx, v, act)
	}
	return r.start(v, act.Account, control.RemoteScript{Pairs: act.Symbols, TimeFrames: act.Timeframes,
		Cron: act.Cron, TickMS: act.TickMS, OrderEvents: act.OrderEvents, Carrier: act.Carrier, MaxCost: act.MaxCost})
}

// Rollback moves the running script to v, keeping its run configuration.
func (r Registry) Rollback(ctx context.Context, v scriptmcp.Version) error {
	if v.Slot != script.SlotSignal {
		return r.Registry.Rollback(ctx, v)
	}
	info, ok := r.signalInfo(v.Name)
	if !ok {
		return errors.New("script is not enabled for this account; use activate_script")
	}
	return r.start(v, info.Account, control.RemoteScript{Pairs: info.Pairs, TimeFrames: info.TimeFrames,
		Cron: info.Cron, TickMS: info.TickMS, OrderEvents: info.OrderEvents, Carrier: info.Carrier, MaxCost: info.MaxCost})
}

func (r Registry) Disable(ctx context.Context, name string) error {
	if a, ok := r.Registry.Active(name); ok && a.Slot == script.SlotSignal && r.Remote.ScriptController() != nil {
		account := r.DefaultAccount
		if info, ok := r.signalInfo(name); ok && account == "" {
			account = info.Account
		}
		return r.command(control.RemoteActionScriptDisable, account, control.RemoteScript{ID: name})
	}
	return r.Registry.Disable(ctx, name)
}
