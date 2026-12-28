package safeguard

import (
	"context"
	"strings"
	"unicode"

	"github.com/banbox/banbot/biz/control"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

const maxKillReasonRunes = 200

// killPasswordSlots bounds concurrent password checks when the approval service is not running.
var killPasswordSlots = make(chan struct{}, 2)

// InitKillSwitch binds the owner's kill switch to this runtime: state file under the data directory,
// approval notifications through the runtime notifier, and restoration of a switch tripped before the last restart.
func (h *Safeguard) InitKillSwitch() {
	if h.Deps.Config == nil || h.Deps.Config.DataDir() == "" {
		return
	}
	if h.Fleet != nil && !h.Fleet.First(h.Deps.Kill) {
		// the kill switch is shared by every account runtime of the process: its state file is bound once
		return
	}
	stop, err := control.EnableKillSwitchPersistence(h.Deps.Kill, h.Deps.Config.DataDir(), h.Deps.Notifications)
	if err != nil {
		log.Warn("kill switch state file problem; the switch is tripped until an admin resets it", zap.Error(err))
	}
	h.killMu.Lock()
	if h.killStop != nil {
		h.killStop()
	}
	h.killStop = stop
	h.killMu.Unlock()
}

// StopKillSwitchPersistence unbinds the state file (tests and shutdown).
func (h *Safeguard) StopKillSwitchPersistence() {
	h.killMu.Lock()
	defer h.killMu.Unlock()
	if h.killStop != nil {
		h.killStop()
		h.killStop = nil
	}
}

func (h *Safeguard) tripKillSwitch(source, reason, by, account string) core.KillSwitchState {
	if h.Deps.Kill.Tripped() {
		// a repeat adds no audit row
		return h.Deps.Kill.State()
	}
	st := h.Deps.Kill.Trip(reason, by)
	h.Remote.RecordControlEvent(source, account, by, "kill_switch", "tripped")
	return st
}

// cleanKillReason trims a free-text reason to a short single line.
func cleanKillReason(reason string) string {
	reason = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, strings.TrimSpace(reason))
	reason = mcp.PlainText(reason)
	if runes := []rune(reason); len(runes) > maxKillReasonRunes {
		reason = string(runes[:maxKillReasonRunes])
	}
	return reason
}

// syncBlockMarker links the blocked config key and the mcp-approvals.block marker to the kill switch on a real account.
func (h *Safeguard) SyncBlockMarker() {
	h.Approvals.SyncBlockMarker()
}

func writeRole(role string) bool {
	switch strings.ToLower(role) {
	case "admin", "operate", "trade":
		return true
	}
	return false
}

// killSwitchStatus is the kill switch with what the caller may do about it.
type killSwitchStatus struct {
	On               bool   `json:"on"`
	Reason           string `json:"reason"`
	By               string `json:"by"`
	AtMS             int64  `json:"at_ms"`
	CanTrip          bool   `json:"can_trip"`
	CanReset         bool   `json:"can_reset"`
	BlockMarker      bool   `json:"block_marker"`
	ApprovalsEnabled bool   `json:"approvals_enabled"`
	RealAccount      bool   `json:"real_account"`
}

func (h *Safeguard) killSwitchView(admin, writer bool) killSwitchStatus {
	a := h.Approvals
	st := h.Deps.Kill.State()
	return killSwitchStatus{On: st.On, Reason: st.Reason, By: st.By, AtMS: st.AtMS, CanTrip: writer, CanReset: admin,
		BlockMarker: a != nil && a.MarkerBlocked(), ApprovalsEnabled: a != nil && h.ApprovalEnvOK(), RealAccount: a != nil && a.Real}
}

type killSwitchIn struct {
	Action   string `json:"action" validate:"required,oneof=trip reset" jsonschema:"trip (any write role) or reset (administrator, with the password)"`
	Reason   string `json:"reason,omitempty" validate:"max=1024"`
	Password string `json:"password,omitempty" validate:"max=1024"`
}

// killSwitchOps are the dashboard routes of the kill switch: GET reads the state and what the caller may do, POST
// trips it (any write role) or resets it (administrator who re-enters the password). The Agent tools are
// get_kill_switch and trip_kill_switch.
func (h *Safeguard) KillSwitchOps() []op.Op {
	return []op.Op{
		op.Operation[*Safeguard, struct{}, killSwitchStatus]{
			Meta: op.Meta{Name: "get_kill_switch_status", Summary: "Read the kill switch and what the caller may do about it", Path: "/kill_switch",
				Level: op.Read, Idempotent: true, NoStore: true, NoMCP: true},
			Handle: func(ctx context.Context, h *Safeguard, _ struct{}) (killSwitchStatus, error) {
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return killSwitchStatus{}, err
				}
				return h.killSwitchView(admin, writeRole(p.Roles[p.Account])), nil
			},
		}.Bind(h),
		op.Operation[*Safeguard, killSwitchIn, killSwitchStatus]{
			Meta: op.Meta{Name: "update_kill_switch", Summary: "Trip the kill switch, or reset it (administrator, password required)", Method: "POST", Path: "/kill_switch",
				Level: op.Read, NoStore: true, NoMCP: true},
			Handle: func(ctx context.Context, h *Safeguard, in killSwitchIn) (killSwitchStatus, error) {
				// approvalCaller copies the strings: they outlive the request (kill switch state, audit queue, notifications)
				p, admin, err := approvalCaller(ctx)
				if err != nil {
					return killSwitchStatus{}, err
				}
				writer := writeRole(p.Roles[p.Account])
				switch in.Action {
				case "trip":
					if !writer {
						return killSwitchStatus{}, forbiddenErr()
					}
					reason := strings.Clone(cleanKillReason(in.Reason))
					if reason == "" {
						reason = "manual"
					}
					h.tripKillSwitch(control.RemoteSourceWeb, reason, p.User, p.Account)
				case "reset":
					if !admin {
						return killSwitchStatus{}, forbiddenErr()
					}
					if in.Password == "" {
						return killSwitchStatus{}, op.Invalid("password", "password is required to reset the kill switch")
					}
					if err := h.checkPassword(p, in.Password); err != nil {
						return killSwitchStatus{}, err
					}
					if a := h.Approvals; a != nil && a.Real && a.MarkerBlocked() {
						return killSwitchStatus{}, fiber.NewError(fiber.StatusConflict, "remove api_server.mcp.approvals.blocked and the mcp-approvals.block marker first")
					}
					h.Deps.Kill.Reset(p.User)
					if a := h.Approvals; a != nil {
						a.ResetFailures()
					}
					h.Remote.RecordControlEvent(control.RemoteSourceWeb, p.Account, p.User, "kill_switch", "reset")
				}
				return h.killSwitchView(admin, writer), nil
			},
		}.Bind(h),
	}
}
