package live

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"strings"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/gofiber/fiber/v2"
)

// REST surface of script pre-authorization (dashboard). Creating a rule and
// approving a proposal or a script change need an admin who re-enters the
// password; revoking and rejecting only lower privileges.
//
//	GET  /api/bot/script_preauth[?script=&include_inactive=1]
//	POST /api/bot/script_preauth                       admin + password
//	POST /api/bot/script_preauth/:id/revoke            write role
//	POST /api/bot/script_preauth/resume                admin + password
//	GET  /api/bot/script_approvals
//	POST /api/bot/script_approvals/:id/approve         admin + password
//	POST /api/bot/script_approvals/:id/reject          admin
func (h *apiHandlers) regScriptPreAuthAPI(api fiber.Router) {
	api.Get("/script_preauth", h.getScriptPreAuth)
	api.Post("/script_preauth", h.postScriptPreAuth)
	api.Post("/script_preauth/resume", h.postScriptPreAuthResume)
	api.Post("/script_preauth/:id/revoke", h.postScriptPreAuthRevoke)
	api.Get("/script_approvals", h.getScriptApprovals)
	api.Post("/script_approvals/:id/approve", h.decideScriptApproval(true))
	api.Post("/script_approvals/:id/reject", h.decideScriptApproval(false))
}

// withScriptAccess is withApprovalAccess with owned copies of the strings:
// fiber reuses its request buffers, and account/user outlive the request in
// stored rules, audit events and notifications.
func (h *apiHandlers) withScriptAccess(c *fiber.Ctx, fn func(account, user string, admin bool) error) error {
	return h.withApprovalAccess(c, func(account, user string, admin bool) error {
		return fn(strings.Clone(account), strings.Clone(user), admin)
	})
}

func decodeStrictJSON(c *fiber.Ctx, out any) error {
	contentType, _, _ := mime.ParseMediaType(c.Get(fiber.HeaderContentType))
	if contentType != fiber.MIMEApplicationJSON || len(c.Body()) > 8192 {
		return fiber.ErrBadRequest
	}
	d := json.NewDecoder(bytes.NewReader(c.Body()))
	d.DisallowUnknownFields()
	if d.Decode(out) != nil || d.Decode(new(any)) != io.EOF {
		return fiber.ErrBadRequest
	}
	return nil
}

func scriptPreAuthStatus(g *biz.ScriptPreAuthGuard) fiber.Map {
	st := core.KillSwitch()
	m := fiber.Map{"kill_switch": st, "latched": g.Latched(), "paused": g.Paused()}
	return m
}

func (h *apiHandlers) getScriptPreAuth(c *fiber.Ctx) error {
	return h.withScriptAccess(c, func(account, user string, admin bool) error {
		g := h.deps.Trading.ScriptPreAuth()
		if g == nil {
			return c.JSON(fiber.Map{"enabled": false, "items": []any{}, "real_account": !h.approvalDryRun()})
		}
		rules, err := g.List(account, strings.TrimSpace(c.Query("script")), c.Query("include_inactive") == "1")
		if err != nil {
			return fiber.NewError(fiber.StatusInternalServerError, "cannot read rules")
		}
		if rules == nil {
			rules = []biz.ScriptPreAuth{}
		}
		st := scriptPreAuthStatus(g)
		return c.JSON(fiber.Map{"enabled": true, "real_account": !h.approvalDryRun(), "can_create": admin && !h.approvalDryRun(),
			"items": rules, "kill_switch": st["kill_switch"], "latched": st["latched"], "paused": st["paused"], "max_valid_hours": 168})
	})
}

type scriptPreAuthCreateReq struct {
	Script           string   `json:"script"`
	Hash             string   `json:"hash"`
	Carrier          string   `json:"carrier"`
	Symbols          []string `json:"symbols"`
	MaxCost          float64  `json:"max_cost"`
	DailyMaxNotional float64  `json:"daily_max_notional"`
	DailyMaxCount    int      `json:"daily_max_count"`
	ReduceOnly       bool     `json:"reduce_only"`
	ValidFromMS      int64    `json:"valid_from_ms"`
	ValidUntilMS     int64    `json:"valid_until_ms"`
	ValidHours       float64  `json:"valid_hours"`
	Password         string   `json:"password"`
}

// scriptHashKnown reports whether a stored version of name has this program hash.
func (h *apiHandlers) scriptHashKnown(ctx context.Context, name, hash string) bool {
	env := h.scriptEnv()
	if env == nil || env.Store == nil {
		return false
	}
	hist, err := env.Store.History(ctx, name)
	if err != nil {
		return false
	}
	for _, v := range hist {
		if v.Hash == hash {
			return true
		}
	}
	return false
}

// POST /api/bot/script_preauth creates a rule. Only an admin who re-enters the
// password may do it; there is no Agent path to this handler.
func (h *apiHandlers) postScriptPreAuth(c *fiber.Ctx) error {
	return h.withScriptAccess(c, func(account, user string, admin bool) error {
		if !admin {
			return fiber.ErrForbidden
		}
		var req scriptPreAuthCreateReq
		if err := decodeStrictJSON(c, &req); err != nil {
			return err
		}
		if req.Password == "" {
			return fiber.ErrBadRequest
		}
		g := h.deps.Trading.ScriptPreAuth()
		if g == nil {
			return fiber.NewError(fiber.StatusServiceUnavailable, "script pre-authorization is not available on this node")
		}
		if h.approvalDryRun() {
			return fiber.NewError(fiber.StatusConflict, "paper/dry_run accounts need no pre-authorization")
		}
		if err := h.authenticatePassword(c, user, req.Password); err != nil {
			return err
		}
		if !h.scriptHashKnown(c.UserContext(), req.Script, strings.TrimSpace(req.Hash)) {
			return fiber.NewError(fiber.StatusBadRequest, "no stored version of the script has this program hash")
		}
		now := time.Now().UnixMilli()
		rule := biz.ScriptPreAuth{
			Script: req.Script, Hash: req.Hash, Account: account, Carrier: req.Carrier, Symbols: req.Symbols,
			MaxCost: req.MaxCost, DailyMaxNotional: req.DailyMaxNotional, DailyMaxCount: req.DailyMaxCount,
			ReduceOnly: req.ReduceOnly, ValidFromMS: req.ValidFromMS, ValidUntilMS: req.ValidUntilMS,
		}
		if rule.ValidFromMS <= 0 {
			rule.ValidFromMS = now
		}
		if rule.ValidUntilMS == 0 && req.ValidHours > 0 {
			rule.ValidUntilMS = rule.ValidFromMS + int64(req.ValidHours*float64(time.Hour/time.Millisecond))
		}
		created, err := g.Create(rule, user)
		if err != nil {
			return fiber.NewError(fiber.StatusBadRequest, err.Error())
		}
		h.afterRuleCreated(account, user, created)
		return c.JSON(created)
	})
}

func (h *apiHandlers) afterRuleCreated(account, user string, r biz.ScriptPreAuth) {
	h.recordScriptControl(account, user, "script_preauth_created", r.ID)
	biz.NotifyApproval(h.deps.Notifications, "script_preauth_created", account, "script_preauth created: "+r.Summary()+" by "+user,
		map[string]any{"script": r.Script, "approval_id": r.ID})
}

func (h *apiHandlers) postScriptPreAuthRevoke(c *fiber.Ctx) error {
	return h.withScriptAccess(c, func(account, user string, admin bool) error {
		roles, _ := c.Locals("accounts").(map[string]string)
		if !writeRole(roles[account]) {
			return fiber.ErrForbidden
		}
		g := h.deps.Trading.ScriptPreAuth()
		if g == nil {
			return fiber.ErrNotFound
		}
		rule, err := g.Get(c.Params("id"))
		if err != nil || rule.Account != account {
			return fiber.ErrNotFound
		}
		out, err := g.Revoke(rule.ID, user)
		if err != nil {
			return fiber.NewError(fiber.StatusInternalServerError, "cannot revoke rule")
		}
		h.recordScriptControl(account, user, "script_preauth_revoked", out.ID)
		biz.NotifyApproval(h.deps.Notifications, "script_preauth_revoked", account, "script_preauth "+out.ID+" revoked by "+user, map[string]any{"script": out.Script})
		return c.JSON(out)
	})
}

// POST /api/bot/script_preauth/resume {"password":"..."} re-enables script
// trading after a kill switch trip was reset. Resetting the switch alone never
// resumes scripts.
func (h *apiHandlers) postScriptPreAuthResume(c *fiber.Ctx) error {
	return h.withScriptAccess(c, func(account, user string, admin bool) error {
		if !admin {
			return fiber.ErrForbidden
		}
		var req struct {
			Password string `json:"password"`
		}
		if err := decodeStrictJSON(c, &req); err != nil || req.Password == "" {
			return fiber.ErrBadRequest
		}
		g := h.deps.Trading.ScriptPreAuth()
		if g == nil {
			return fiber.ErrNotFound
		}
		if err := h.authenticatePassword(c, user, req.Password); err != nil {
			return err
		}
		if err := g.Resume(user); err != nil {
			return fiber.NewError(fiber.StatusConflict, err.Error())
		}
		h.recordScriptControl(account, user, "script_trading", "resumed")
		return c.JSON(scriptPreAuthStatus(g))
	})
}

func (h *apiHandlers) getScriptApprovals(c *fiber.Ctx) error {
	return h.withScriptAccess(c, func(account, user string, admin bool) error {
		items := h.scriptProposals().list(account)
		if !admin {
			own := items[:0]
			for _, it := range items {
				if it.Applicant == user {
					own = append(own, it)
				}
			}
			items = own
		}
		if items == nil {
			items = []scriptPending{}
		}
		pending := 0
		for _, it := range items {
			if it.Status == "pending" {
				pending++
			}
		}
		return c.JSON(fiber.Map{"items": items, "pending_count": pending, "can_approve": admin, "ttl_seconds": int(scriptProposalTTL.Seconds())})
	})
}

func (h *apiHandlers) decideScriptApproval(approve bool) fiber.Handler {
	return func(c *fiber.Ctx) error {
		return h.withScriptAccess(c, func(account, user string, admin bool) error {
			if !admin {
				return fiber.ErrForbidden
			}
			store, id := h.scriptProposals(), c.Params("id")
			cur, ok := store.get(id)
			if !ok || cur.Account != account {
				return fiber.ErrNotFound
			}
			if user == cur.Applicant {
				return fiber.ErrForbidden
			}
			if approve {
				var req struct {
					Password string `json:"password"`
				}
				if err := decodeStrictJSON(c, &req); err != nil || req.Password == "" {
					return fiber.ErrBadRequest
				}
				if err := h.authenticatePassword(c, user, req.Password); err != nil {
					return err
				}
			}
			it, err := store.claim(id, account, user)
			if err != nil {
				if err == errScriptPendingNotFound {
					return fiber.ErrNotFound
				}
				return fiber.ErrConflict
			}
			if !approve {
				out := store.finish(id, "rejected", "rejected by "+user, nil)
				biz.NotifyApproval(h.deps.Notifications, "script_approval_rejected", account, "script approval "+id+" rejected by "+user, map[string]any{"approval_id": id})
				return c.JSON(out)
			}
			return h.executeScriptApproval(c, store, it, account, user)
		})
	}
}

func (h *apiHandlers) executeScriptApproval(c *fiber.Ctx, store *scriptProposals, it *scriptPending, account, user string) error {
	fail := func(status, reason string, code int) error {
		out := store.finish(it.ID, status, reason, nil)
		biz.NotifyApproval(h.deps.Notifications, "script_approval_"+status, account, "script approval "+it.ID+" "+status+": "+reason, map[string]any{"approval_id": it.ID})
		_ = out
		return fiber.NewError(code, reason)
	}
	if core.KillSwitchTripped() {
		return fail("stale", "the kill switch is tripped", fiber.StatusConflict)
	}
	if it.Kind == "preauth" {
		g := h.deps.Trading.ScriptPreAuth()
		if g == nil || it.Rule == nil {
			return fail("failed", "script pre-authorization is not available", fiber.StatusServiceUnavailable)
		}
		if !h.scriptHashKnown(c.UserContext(), it.Rule.Script, it.Rule.Hash) {
			return fail("stale", "the script version no longer exists", fiber.StatusConflict)
		}
		rule := *it.Rule
		rule.ValidFromMS = time.Now().UnixMilli()
		rule.ValidUntilMS = rule.ValidFromMS + int64(it.ValidHours*float64(time.Hour/time.Millisecond))
		created, err := g.Create(rule, user)
		if err != nil {
			return fail("failed", err.Error(), fiber.StatusBadRequest)
		}
		h.afterRuleCreated(account, user, created)
		return c.JSON(store.finish(it.ID, "approved", "", &created))
	}
	fp, err := it.recheck(c.UserContext())
	if err != nil || fp != it.Fingerprint {
		return fail("stale", "the script, activation or pre-authorization changed since the request; ask the agent to request again", fiber.StatusConflict)
	}
	if err := it.apply(c.UserContext()); err != nil {
		return fail("failed", "apply failed: "+err.Error(), fiber.StatusConflict)
	}
	h.recordScriptControl(account, user, "script_"+it.Kind, it.Script)
	biz.NotifyApproval(h.deps.Notifications, "script_"+it.Kind+"_approved", account, it.Kind+" of script "+it.Script+" approved by "+user, map[string]any{"approval_id": it.ID})
	return c.JSON(store.finish(it.ID, "approved", "", nil))
}
