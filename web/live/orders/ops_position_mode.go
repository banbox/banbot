package orders

import (
	"context"
	"errors"
	"strings"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/entry/preflight"
	"github.com/banbox/banbot/execution/account"
	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/live/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// Reasons of a refused or failed position-mode switch (ToolError.Details["reason"]): a UI can act on them.
const (
	ModeReasonBusy         = "open_positions_or_orders"
	ModeReasonPermission   = "no_permission"
	ModeReasonUnsupported  = "unsupported"
	ModeReasonHubRobot     = "hub_robot"
	ModeReasonInvalidMode  = "invalid_mode"
	ModeReasonUnreadable   = "mode_unreadable"
	ModeReasonVenueRefused = "venue_refused"
)

type positionModeIn struct {
	// Mode is the position mode to switch to: oneway or hedge.
	Mode           string `json:"mode"`
	IdempotencyKey string `json:"idempotency_key,omitempty"`
}

// positionModeOut is the position-mode state of an account: what the policy asks for, what the exchange reports,
// and the start-gate verdict (the same preflight.EvaluatePositionMode `tool check-account` reports).
type positionModeOut struct {
	Account string `json:"account"`
	// Policy is accounts.<name>.position_mode (oneway, hedge or auto).
	Policy string `json:"policy"`
	// Reported is the mode the exchange account is in (hedge or oneway), "" when it is not known.
	Reported string `json:"reported"`
	// Effective is the mode the account trades in when the policy accepts Reported, else "".
	Effective string `json:"effective,omitempty"`
	// Switchable says the venue's adapter can switch the account's mode and Caps what it needs.
	Switchable bool                         `json:"switchable"`
	Caps       banexg.PositionModeCaps      `json:"caps"`
	Issue      *preflight.PositionModeIssue `json:"issue,omitempty"`
	// Changed and Before describe a switch just made; RestartRequired says the running robot was shaped for the
	// previous mode and must restart to trade in the new one.
	Changed         bool   `json:"changed,omitempty"`
	Before          string `json:"before,omitempty"`
	RestartRequired bool   `json:"restart_required,omitempty"`
}

// PositionModeOps are the dashboard routes of the account's position mode: a read and the explicit switch.
func (h *Orders) PositionModeOps() []op.Op {
	return []op.Op{
		common.AccountOp(h.Core, op.Meta{Name: "get_position_mode", Path: "/position_mode", Level: op.Read, Idempotent: true,
			Summary: "Read the position mode (one-way or hedge) of the exchange account against the account's position_mode policy"},
			func(ctx context.Context, account string, _ struct{}) (positionModeOut, error) {
				return h.positionModeState(ctx, account)
			}),
		common.AccountWriteOp(h.Core, "admin", op.Meta{Name: "set_position_mode", Path: "/position_mode", Method: "POST", Level: op.Trade,
			Summary: "Switch the exchange account to one-way or hedge position mode. Refused while the account has positions or open orders, or when the key may not change it"},
			h.setPositionMode),
	}
}

func modeError(code, reason, message string) *mcp.ToolError {
	return &mcp.ToolError{Code: code, Stage: "execution", Field: "mode", Reason: message, Details: map[string]string{"reason": reason}}
}

// positionModeState evaluates the account's position mode under its policy.
func (h *Orders) positionModeState(ctx context.Context, acc string) (positionModeOut, error) {
	out := positionModeOut{Account: acc, Policy: h.Deps.ConfigView().PositionModeOf(acc)}
	if h.UnboundAccount(acc) {
		return out, modeError(mcp.CodeConflict, ModeReasonHubRobot, "this robot holds no exchange session for the account; read the position mode from the Hub host")
	}
	// a simulated (dry_run) account has no exchange account to ask: it trades one-way unless the policy says hedge
	if h.Deps.ConfigView().Env == core.RunEnvDryRun {
		out.Reported = banexg.PosModeOneWay
		if out.Policy == config.PositionModeHedge {
			out.Reported = banexg.PosModeHedge
		}
		out.Effective = out.Reported
		return out, nil
	}
	if h.HubCredentialsRequired() {
		return out, modeError(mcp.CodeConflict, ModeReasonHubRobot, common.ErrHubPrivateData)
	}
	exchange, err := h.AccountExchange(acc)
	if err != nil {
		return out, err
	}
	out.Caps = exgvenue.PositionModeCaps(exchange)
	_, out.Switchable = exgvenue.Capability[banexg.PositionModeSetter](exchange)
	reported, readErr := preflight.ReadPositionMode(ctx, exchange, acc)
	if readErr != nil {
		reason := readErr.Error()
		var typed *errs.Error
		if errors.As(readErr, &typed) {
			reason = typed.Short() // the full text carries a stack trace
		}
		return out, modeError(mcp.CodeUnavailable, ModeReasonUnreadable, "the exchange did not report its position mode: "+reason)
	}
	check := preflight.EvaluatePositionMode(out.Policy, reported, exchange)
	out.Reported, out.Effective, out.Issue = reported, check.Effective, check.Issue
	return out, nil
}

func (h *Orders) setPositionMode(ctx context.Context, acc string, in positionModeIn) (positionModeOut, error) {
	mode, perr := banexg.ParsePositionModeArg(strings.TrimSpace(in.Mode))
	if perr != nil {
		return positionModeOut{}, modeError(mcp.CodeInvalidArgument, ModeReasonInvalidMode, "mode must be oneway or hedge")
	}
	if h.UnboundAccount(acc) {
		return positionModeOut{}, modeError(mcp.CodeConflict, ModeReasonHubRobot, "this robot holds no exchange session for the account; switch the position mode from the Hub host")
	}
	if h.Deps.ConfigView().Env == core.RunEnvDryRun {
		return positionModeOut{}, modeError(mcp.CodeConflict, ModeReasonUnsupported, "a dry_run account has no exchange account to switch; set accounts.<name>.position_mode and restart")
	}
	if h.HubCredentialsRequired() {
		return positionModeOut{}, modeError(mcp.CodeConflict, ModeReasonHubRobot, common.ErrHubPrivateData)
	}
	exchange, err := h.AccountExchange(acc)
	if err != nil {
		return positionModeOut{}, err
	}
	if !exgvenue.Supports[banexg.PositionModeSetter](exchange) {
		return positionModeOut{}, modeError(mcp.CodeConflict, ModeReasonUnsupported, "the venue of this account cannot switch the position mode through its adapter; switch it in the exchange settings")
	}
	p, _ := op.PrincipalFrom(ctx)
	var switched control.PositionModeSwitchResult
	_, runErr := h.Remote.Run(control.RemoteCommand{
		Source: control.RemoteSourceWeb, Actor: strings.Clone(p.IP), Account: strings.Clone(acc),
		Action: control.RemoteActionSetPositionMode, Idempotency: common.IdempotencyKey(ctx, in.IdempotencyKey),
		Confirmed: true, PositionMode: mode,
		ExecPositionMode: func(mode string) (control.PositionModeSwitchResult, *errs.Error) {
			var execErr error
			switched, execErr = h.switchPositionMode(ctx, acc, exchange, mode)
			return switched, positionModeFailure(execErr)
		},
	})
	if runErr != nil {
		return positionModeOut{}, typedModeError(runErr)
	}
	// the account is checked again against its policy with what the exchange now reports
	out, stateErr := h.positionModeState(ctx, acc)
	out.Changed, out.Before = switched.Changed, switched.Before
	out.RestartRequired = switched.Changed
	return out, stateErr
}

// switchPositionMode runs the switch through the account's single writer: the execution account's owner (which
// refuses while its ledger holds a position or a working order), else the venue directly with the order manager's
// own open orders as the guard.
func (h *Orders) switchPositionMode(ctx context.Context, acc string, exchange banexg.Venue, mode string) (control.PositionModeSwitchResult, error) {
	if borrow := h.Deps.SharedExecution; borrow != nil {
		res, err := borrow.SwitchPositionMode(ctx, mode)
		return control.PositionModeSwitchResult{Before: res.Before, After: res.After, Changed: res.Changed}, err
	}
	openOds, lock := h.OpenOrders(acc)
	if lock != nil {
		lock.Lock()
		busy := false
		for _, od := range openOds {
			busy = busy || od.Status < ormo.InOutStatusFullExit
		}
		lock.Unlock()
		if busy {
			return control.PositionModeSwitchResult{}, account.ErrPositionModeBusy
		}
	}
	before, readErr := preflight.ReadPositionMode(ctx, exchange, acc)
	if readErr != nil {
		return control.PositionModeSwitchResult{}, readErr
	}
	if before == mode {
		return control.PositionModeSwitchResult{Before: before, After: before}, nil
	}
	setter, capErr := exgvenue.Require[banexg.PositionModeSetter](exchange)
	if capErr != nil {
		return control.PositionModeSwitchResult{}, capErr
	}
	params := map[string]interface{}{banexg.ParamAccount: acc, banexg.ParamContext: ctx}
	if setErr := setter.SetPositionMode(mode, params); setErr != nil {
		return control.PositionModeSwitchResult{}, setErr
	}
	after, readErr := preflight.ReadPositionMode(ctx, exchange, acc)
	return control.PositionModeSwitchResult{Before: before, After: after, Changed: true}, readErr
}

// positionModeFailure maps a failed switch to the typed refusal the Dashboard shows; the reason says whether the
// positions/orders must go first, the key may not do it, or the venue cannot.
func positionModeFailure(err error) *errs.Error {
	if err == nil {
		return nil
	}
	var typed *errs.Error
	switch {
	case errors.Is(err, account.ErrPositionModeBusy):
		return errs.NewMsg(errs.CodePositionModeConflict, "%s: %s", ModeReasonBusy, err.Error())
	case errors.Is(err, account.ErrPositionModeUnsupported):
		return errs.NewMsg(errs.CodeNotSupport, "%s: %s", ModeReasonUnsupported, err.Error())
	case errors.As(err, &typed):
		switch typed.Code {
		case errs.CodePositionModeConflict:
			return errs.NewMsg(errs.CodePositionModeConflict, "%s: the exchange refused the switch while the account has positions or open orders: %s", ModeReasonBusy, typed.Message())
		case errs.CodeForbidden, errs.CodeUnauthorized, errs.CodeNoTrade, errs.CodeAccountRestricted:
			return errs.NewMsg(errs.CodeForbidden, "%s: the API key may not change the position mode: %s", ModeReasonPermission, typed.Message())
		case errs.CodeNotSupport:
			return errs.NewMsg(errs.CodeNotSupport, "%s: %s", ModeReasonUnsupported, typed.Message())
		}
		return errs.NewMsg(typed.Code, "%s: %s", ModeReasonVenueRefused, typed.Message())
	}
	return errs.NewMsg(core.ErrRunTime, "%s: %s", ModeReasonVenueRefused, err.Error())
}

// typedModeError gives a refused switch its ToolError: Details["reason"] is one of the ModeReason constants.
func typedModeError(err *errs.Error) error {
	reason, message, found := strings.Cut(err.Message(), ": ")
	codes := map[string]string{ModeReasonBusy: mcp.CodeConflict, ModeReasonPermission: mcp.CodeForbidden,
		ModeReasonUnsupported: mcp.CodeConflict, ModeReasonVenueRefused: mcp.CodeUnavailable}
	code, known := codes[reason]
	if !found || !known {
		return errors.New(err.Error())
	}
	return modeError(code, reason, message)
}
