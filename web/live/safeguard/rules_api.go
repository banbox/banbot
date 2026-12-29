package safeguard

import (
	"context"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/script/signal"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
)

type ruleEventsIn struct {
	After int64 `json:"after,omitempty" query:"after" validate:"min=0"`
	Limit int   `json:"limit,omitempty" query:"limit" validate:"min=0"`
}

// rules is the rule host of the caller's account.
func (h *Safeguard) rules(ctx context.Context) (control.RuleController, op.Principal, error) {
	p, _, err := approvalCaller(ctx)
	if err != nil {
		return nil, p, err
	}
	c := control.RuleControllerOf(h.Deps.Trading)
	if c == nil || c.Account() != p.Account {
		return nil, p, conflictErr("this robot runs no scripts for the account: rules are unavailable")
	}
	return c, p, nil
}

// RuleOps are the bot rule API of a managing site (see script/signal/botapi.go). They are not Agent tools.
func (h *Safeguard) RuleOps() []op.Op {
	meta := func(name, summary, method, path string, level op.Level) op.Meta {
		return op.Meta{Name: name, Summary: summary, Method: method, Path: path, Level: level, NoStore: true, NoMCP: true}
	}
	return []op.Op{
		op.Operation[*Safeguard, struct{}, signal.RulesState]{
			Meta: meta("get_rules", "Read what the robot does with the synced rules", "GET", "/rules", op.Read),
			Handle: func(ctx context.Context, h *Safeguard, _ struct{}) (signal.RulesState, error) {
				c, _, err := h.rules(ctx)
				if err != nil {
					return signal.RulesState{}, err
				}
				return c.State(), nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, signal.DesiredSet, signal.RulesState]{
			Meta: meta("put_rules", "Replace the rules of the account", "PUT", "/rules", op.Trade),
			Handle: func(ctx context.Context, h *Safeguard, in signal.DesiredSet) (signal.RulesState, error) {
				c, p, err := h.rules(ctx)
				if err != nil {
					return signal.RulesState{}, err
				}
				st, err := c.Sync(in)
				if err != nil {
					return st, err
				}
				h.Remote.RecordControlEvent(control.RemoteSourceWeb, p.Account, p.User, "rules_sync", "ok")
				return st, nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, ruleEventsIn, signal.EventsPage]{
			Meta: meta("get_rule_events", "Read the rule event journal after a cursor", "GET", "/rules/events", op.Read),
			Handle: func(ctx context.Context, h *Safeguard, in ruleEventsIn) (signal.EventsPage, error) {
				c, _, err := h.rules(ctx)
				if err != nil {
					return signal.EventsPage{}, err
				}
				return c.Events(in.After, in.Limit)
			},
		}.Bind(h),
		op.Operation[*Safeguard, signal.ReplayRequest, *signal.ReplayResult]{
			Meta: meta("replay_rule", "Evaluate a rule over history without effects", "POST", "/rules/replay", op.Trade),
			Handle: func(ctx context.Context, h *Safeguard, in signal.ReplayRequest) (*signal.ReplayResult, error) {
				c, _, err := h.rules(ctx)
				if err != nil {
					return nil, err
				}
				res, err := c.Replay(ctx, in)
				if err != nil {
					return nil, &mcp.ToolError{Code: mcp.CodeInvalidArgument, Stage: "replay", Reason: err.Error()}
				}
				return res, nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, struct{}, signal.RulesState]{
			Meta: meta("kill_rules", "Stop every trade action of the rules until a sync with resume", "POST", "/rules/kill", op.Operate),
			Handle: func(ctx context.Context, h *Safeguard, _ struct{}) (signal.RulesState, error) {
				c, p, err := h.rules(ctx)
				if err != nil {
					return signal.RulesState{}, err
				}
				st, err := c.Kill(p.User)
				h.Remote.RecordControlEvent(control.RemoteSourceWeb, p.Account, p.User, "rules_kill", "ok")
				return st, err
			},
		}.Bind(h),
	}
}
