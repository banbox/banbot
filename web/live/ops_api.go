package live

import (
	"strconv"
	"strings"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/gofiber/fiber/v2"
)

func (h *apiHandlers) regOpsAPI(api fiber.Router) {
	api.Get("/ops", h.getOps)
	api.Get("/remote_audit", h.getRemoteAudit)
	api.Post("/force_enter", h.postOps(biz.RemoteActionForceEnter))
	api.Post("/set_job_params", h.postOps(biz.RemoteActionSetJobParams))
	api.Post("/set_job_enabled", h.postOps(biz.RemoteActionSetJobEnabled))
	api.Post("/set_entry_pause", h.postOps(biz.RemoteActionSetEntryPause))
}

func canWriteOps(c *fiber.Ctx, account string) bool {
	if roles, ok := c.Locals("accounts").(map[string]string); ok {
		return strings.EqualFold(roles[account], "admin")
	}
	// RegisterBotAPI delegates access control to its caller.
	return c.Locals("user") == nil
}

func (h *apiHandlers) getOps(c *fiber.Ctx) error {
	return wrapAccount(c, func(account string) error {
		return c.JSON(fiber.Map{
			"can_write":      canWriteOps(c, account) && h.remote.CanOperate(account),
			"entry_until_ms": h.remote.EntryPauseUntil(account),
			"jobs":           h.remote.JobControls(account),
		})
	})
}

type opsRequest struct {
	biz.RemoteJobID
	biz.RemoteEntry
	Enabled        *bool               `json:"enabled"`
	DisableHours   int                 `json:"disable_hours"`
	Params         map[string]*float64 `json:"params"`
	Confirm        bool                `json:"confirm"`
	IdempotencyKey string              `json:"idempotency_key"`
}

func (h *apiHandlers) postOps(action string) fiber.Handler {
	return func(c *fiber.Ctx) error {
		return wrapAccount(c, func(account string) error {
			if !canWriteOps(c, account) {
				return fiber.NewError(fiber.StatusForbidden, "administrator role required")
			}
			var body opsRequest
			if err := c.BodyParser(&body); err != nil {
				return fiber.NewError(fiber.StatusBadRequest, "invalid operation body")
			}
			key := c.Get("Idempotency-Key")
			if len(key) > 128 || len(body.IdempotencyKey) > 128 || key != "" && body.IdempotencyKey != "" && key != body.IdempotencyKey {
				return fiber.NewError(fiber.StatusBadRequest, "invalid idempotency key")
			}
			if key == "" {
				key = body.IdempotencyKey
			}
			if (action == biz.RemoteActionSetJobEnabled || action == biz.RemoteActionSetEntryPause) && body.Enabled == nil {
				return fiber.NewError(fiber.StatusBadRequest, "enabled is required")
			}
			actor, _ := c.Locals("user").(string)
			if actor == "" {
				actor = strings.Clone(c.IP())
			}
			params := make(map[string]float64, len(body.Params))
			for name, value := range body.Params {
				if value == nil {
					return fiber.NewError(fiber.StatusBadRequest, "strategy parameter values must be numeric")
				}
				params[name] = *value
			}
			res, err := h.remote.Run(biz.RemoteCommand{
				Source: biz.RemoteSourceWeb, Actor: actor, Account: strings.Clone(account), Action: action, Idempotency: key,
				Job: body.RemoteJobID, Entry: body.RemoteEntry, Params: params, Confirmed: body.Confirm,
				Enable: body.Enabled != nil && *body.Enabled, DisableHours: body.DisableHours,
			})
			if err != nil {
				if err.Code == core.ErrOutOfResource {
					return fiber.NewError(fiber.StatusTooManyRequests, err.Short())
				}
				return err
			}
			return c.JSON(fiber.Map{"idempotent": res.Idempotent, "submitted": res.Submitted, "entry_until_ms": res.UntilMS})
		})
	}
}

func (h *apiHandlers) getRemoteAudit(c *fiber.Ctx) error {
	return wrapAccount(c, func(account string) error {
		limit := 100
		if raw := c.Query("limit"); raw != "" {
			value, err := strconv.Atoi(raw)
			if err != nil || value < 1 || value > 200 {
				return fiber.NewError(fiber.StatusBadRequest, "limit must be 1 to 200")
			}
			limit = value
		}
		records, err := h.remote.RemoteAudit(biz.RemoteAuditFilter{
			Account: account, Source: c.Query("source"), Action: c.Query("action"), Actor: c.Query("actor"), Limit: limit,
		})
		if err != nil {
			return err
		}
		for i := range records {
			records[i].ApprovalID = ""
		}
		return c.JSON(fiber.Map{"records": records, "dropped": h.remote.RemoteAuditDropped()})
	})
}
