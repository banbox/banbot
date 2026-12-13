package live

import (
	"context"
	"strings"

	ctl "github.com/banbox/banbot/control"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/gofiber/fiber/v2"
)

// remoteOpIn is what the dashboard's remote controls share: the confirmation and the idempotency key, which may
// also arrive as the Idempotency-Key header.
type remoteOpIn struct {
	Confirm        bool   `json:"confirm,omitempty" jsonschema:"Confirms an action that needs confirmation (manual entry)"`
	IdempotencyKey string `json:"idempotency_key,omitempty" validate:"max=128" jsonschema:"Stable key; a repeat with the same payload returns the first result"`
}

type forceEnterReq struct {
	remoteOpIn
	ctl.RemoteJobID
	ctl.RemoteEntry
}

type jobParamsReq struct {
	remoteOpIn
	ctl.RemoteJobID
	Params map[string]*float64 `json:"params"`
}

type jobEnabledReq struct {
	remoteOpIn
	ctl.RemoteJobID
	Enabled *bool `json:"enabled" validate:"required"`
}

type entryPauseReq struct {
	remoteOpIn
	Enabled      *bool `json:"enabled" validate:"required"`
	DisableHours int   `json:"disable_hours,omitempty" validate:"gte=0"`
}

// remoteResult is the reply of a remote control action.
type remoteResult struct {
	Idempotent   bool  `json:"idempotent"`
	Submitted    bool  `json:"submitted"`
	EntryUntilMS int64 `json:"entry_until_ms"`
}

// adminOnly makes op fail with 403 before its input is decoded unless the caller administers the account, so
// a caller without the role learns nothing about the input rules.
type adminOnly struct{ op.Op }

func (a adminOnly) Call(ctx context.Context, decode func(any) error) (any, error) {
	if p, _ := op.PrincipalFrom(ctx); !principalIsAdmin(p) {
		return nil, &mcp.ToolError{Code: mcp.CodeForbidden, Stage: "authorization", Field: "role", Reason: "administrator role required"}
	}
	return a.Op.Call(ctx, decode)
}

// runRemote runs one remote control action of the caller's account through the command service.
func (h *apiHandlers) runRemote(ctx context.Context, in remoteOpIn, cmd ctl.RemoteCommand) (remoteResult, error) {
	p, err := op.RequireAccount(ctx)
	if err != nil {
		return remoteResult{}, err
	}
	key := p.IdempotencyKey
	if len(key) > 128 || key != "" && in.IdempotencyKey != "" && key != in.IdempotencyKey {
		return remoteResult{}, op.Invalid("idempotency_key", "invalid idempotency key")
	}
	if key == "" {
		key = in.IdempotencyKey
	}
	actor := p.User
	if actor == "" {
		actor = p.IP
	}
	// the request buffer is pooled while the command outlives the request
	cmd.Source, cmd.Actor, cmd.Account = ctl.RemoteSourceWeb, strings.Clone(actor), strings.Clone(p.Account)
	cmd.Idempotency, cmd.Confirmed = strings.Clone(key), in.Confirm
	res, rerr := h.remote.Run(cmd)
	if rerr != nil {
		if rerr.Code == core.ErrOutOfResource {
			return remoteResult{}, fiber.NewError(fiber.StatusTooManyRequests, rerr.Short())
		}
		return remoteResult{}, rerr
	}
	return remoteResult{Idempotent: res.Idempotent, Submitted: res.Submitted, EntryUntilMS: res.UntilMS}, nil
}

// remoteControlOps are the dashboard's remote controls (administrator role): manual entry, strategy parameters, job
// switch and entry pause. They are REST only; the Agent files the same actions as approval requests
// (set_trading_switch and friends).
func (h *apiHandlers) remoteControlOps() []op.Op {
	meta := func(name, summary, path string, level op.Level) op.Meta {
		return op.Meta{Name: name, Summary: summary, Method: "POST", Path: path, Level: level, NoMCP: true}
	}
	return []op.Op{
		adminOnly{op.Operation[*apiHandlers, forceEnterReq, remoteResult]{
			Meta: meta("remote_force_enter", "Submit a manual entry through an active strategy task", "/force_enter", op.Trade),
			Handle: func(ctx context.Context, h *apiHandlers, in forceEnterReq) (remoteResult, error) {
				return h.runRemote(ctx, in.remoteOpIn, ctl.RemoteCommand{Action: ctl.RemoteActionForceEnter, Job: in.RemoteJobID, Entry: in.RemoteEntry})
			}}.Bind(h)},
		adminOnly{op.Operation[*apiHandlers, jobParamsReq, remoteResult]{
			Meta: meta("remote_set_job_params", "Set declared numeric parameters on one active strategy task", "/set_job_params", op.Trade),
			Handle: func(ctx context.Context, h *apiHandlers, in jobParamsReq) (remoteResult, error) {
				params := make(map[string]float64, len(in.Params))
				for name, value := range in.Params {
					if value == nil {
						return remoteResult{}, fiber.NewError(fiber.StatusBadRequest, "strategy parameter values must be numeric")
					}
					params[name] = *value
				}
				return h.runRemote(ctx, in.remoteOpIn, ctl.RemoteCommand{Action: ctl.RemoteActionSetJobParams, Job: in.RemoteJobID, Params: params})
			}}.Bind(h)},
		adminOnly{op.Operation[*apiHandlers, jobEnabledReq, remoteResult]{
			Meta: meta("remote_set_job_enabled", "Pause or resume new entries for a strategy task", "/set_job_enabled", op.Operate),
			Handle: func(ctx context.Context, h *apiHandlers, in jobEnabledReq) (remoteResult, error) {
				return h.runRemote(ctx, in.remoteOpIn, ctl.RemoteCommand{Action: ctl.RemoteActionSetJobEnabled, Job: in.RemoteJobID, Enable: *in.Enabled})
			}}.Bind(h)},
		adminOnly{op.Operation[*apiHandlers, entryPauseReq, remoteResult]{
			Meta: meta("remote_set_entry_pause", "Resume new entries or pause them for a number of hours", "/set_entry_pause", op.Operate),
			Handle: func(ctx context.Context, h *apiHandlers, in entryPauseReq) (remoteResult, error) {
				return h.runRemote(ctx, in.remoteOpIn, ctl.RemoteCommand{Action: ctl.RemoteActionSetEntryPause, Enable: *in.Enabled, DisableHours: in.DisableHours})
			}}.Bind(h)},
	}
}
