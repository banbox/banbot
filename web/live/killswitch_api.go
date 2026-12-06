package live

import (
	"bytes"
	"encoding/json"
	"io"
	"mime"
	"strings"
	"sync"
	"unicode"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/log"
	"github.com/gofiber/fiber/v2"
	"go.uber.org/zap"
)

const maxKillReasonRunes = 200

var (
	killStopMu sync.Mutex
	killStop   func()
	// killPasswordSlots bounds concurrent password checks when the approval service is not running.
	killPasswordSlots = make(chan struct{}, 2)
)

// initKillSwitch binds the process-wide kill switch to this runtime: state file under the data directory,
// notification routing, and restoration of a switch tripped before the last restart.
func (h *apiHandlers) initKillSwitch() {
	if !h.runtime() {
		return
	}
	if h.deps.Notifications != nil {
		biz.SetApprovalNotifier(h.deps.Notifications.SendMsg)
	} else {
		biz.SetApprovalNotifier(nil)
	}
	if h.deps.Config == nil || h.deps.Config.DataDir == "" {
		return
	}
	stop, err := biz.EnableKillSwitchPersistence(h.deps.Config.DataDir)
	if err != nil {
		log.Warn("kill switch state file problem; the switch is tripped until an admin resets it", zap.Error(err))
	}
	killStopMu.Lock()
	if killStop != nil {
		killStop()
	}
	killStop = stop
	killStopMu.Unlock()
}

// stopKillSwitchPersistence unbinds the state file (tests and shutdown).
func stopKillSwitchPersistence() {
	killStopMu.Lock()
	defer killStopMu.Unlock()
	if killStop != nil {
		killStop()
		killStop = nil
	}
}

func (h *apiHandlers) tripKillSwitch(reason, by, account string) core.KillSwitchState {
	st := core.TripKillSwitch(reason, by)
	h.remote.RecordControlEvent(account, by, "kill_switch", "tripped")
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
	if runes := []rune(reason); len(runes) > maxKillReasonRunes {
		reason = string(runes[:maxKillReasonRunes])
	}
	return reason
}

// syncBlockMarker links the blocked config key and the mcp-approvals.block marker to the kill switch on a real account.
func (h *apiHandlers) syncBlockMarker() {
	a := h.approvals
	if a == nil || !a.real || core.KillSwitchTripped() || !a.markerBlocked() {
		return
	}
	h.tripKillSwitch("approvals_blocked", "system", a.realAccount)
}

func (h *apiHandlers) regKillSwitchAPI(api fiber.Router) {
	api.Get("/kill_switch", h.getKillSwitch)
	api.Post("/kill_switch", h.postKillSwitch)
}

func writeRole(role string) bool {
	switch strings.ToLower(role) {
	case "admin", "operate", "trade":
		return true
	}
	return false
}

func (h *apiHandlers) killSwitchView(account string, admin, writer bool) fiber.Map {
	a := h.approvals
	st := core.KillSwitch()
	return fiber.Map{"on": st.On, "reason": st.Reason, "by": st.By, "at_ms": st.AtMS,
		"can_trip": writer, "can_reset": admin,
		"block_marker":      a != nil && a.markerBlocked(),
		"approvals_enabled": a != nil && h.approvalEnvOK(),
		"real_account":      a != nil && a.real}
}

// GET /api/bot/kill_switch returns the current state and what the caller may do.
func (h *apiHandlers) getKillSwitch(c *fiber.Ctx) error {
	return h.withApprovalAccess(c, func(account, user string, admin bool) error {
		roles, _ := c.Locals("accounts").(map[string]string)
		return c.JSON(h.killSwitchView(account, admin, writeRole(roles[account])))
	})
}

type killSwitchRequest struct {
	Action   string `json:"action"`
	Reason   string `json:"reason"`
	Password string `json:"password"`
}

// POST /api/bot/kill_switch {"action":"trip","reason":"..."} by any write role, or
// {"action":"reset","password":"..."} by an admin who re-enters the password.
func (h *apiHandlers) postKillSwitch(c *fiber.Ctx) error {
	return h.withApprovalAccess(c, func(account, user string, admin bool) error {
		// These strings outlive the request (kill switch state, audit queue, notifications); the request
		// buffer is pooled, so copy them.
		account, user = strings.Clone(account), strings.Clone(user)
		roles, _ := c.Locals("accounts").(map[string]string)
		contentType, _, _ := mime.ParseMediaType(c.Get(fiber.HeaderContentType))
		if contentType != fiber.MIMEApplicationJSON || len(c.Body()) > 4096 {
			return fiber.ErrBadRequest
		}
		var req killSwitchRequest
		d := json.NewDecoder(bytes.NewReader(c.Body()))
		d.DisallowUnknownFields()
		if d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF {
			return fiber.ErrBadRequest
		}
		switch req.Action {
		case "trip":
			if !writeRole(roles[account]) {
				return fiber.ErrForbidden
			}
			reason := strings.Clone(cleanKillReason(req.Reason))
			if reason == "" {
				reason = "manual"
			}
			h.tripKillSwitch(reason, user, account)
		case "reset":
			if !admin {
				return fiber.ErrForbidden
			}
			if req.Password == "" {
				return fiber.ErrBadRequest
			}
			if err := h.authenticatePassword(c, user, req.Password); err != nil {
				return err
			}
			if a := h.approvals; a != nil && a.real && a.markerBlocked() {
				return fiber.NewError(fiber.StatusConflict, "remove api_server.mcp.approvals.blocked and the mcp-approvals.block marker first")
			}
			core.ResetKillSwitch(user)
			a := h.approvals
			if a != nil {
				a.failStreak.Store(0)
			}
			h.remote.RecordControlEvent(account, user, "kill_switch", "reset")
		default:
			return fiber.NewError(fiber.StatusBadRequest, "action must be trip or reset")
		}
		return c.JSON(h.killSwitchView(account, admin, writeRole(roles[account])))
	})
}
