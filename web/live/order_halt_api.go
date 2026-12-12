package live

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"mime"
	"strings"

	"github.com/banbox/banbot/execution"
	"github.com/gofiber/fiber/v2"
)

// The order-rate guard of an execution account halts sending when more than order_guard.max_orders orders leave
// within order_guard.window_secs. The halt is stored with the account, so it outlives a restart; this endpoint
// is the explicit reset (the Hub RPC `reset-order-halt` is the same operation for a Hub account).
//
//	GET  /api/bot/order_halt                    the halted state (status.order_halt carries the same)
//	POST /api/bot/order_halt {"action":"reset"} administrator role; clears the halt and records who did it

func (h *apiHandlers) regOrderHaltAPI(api fiber.Router) {
	api.Get("/order_halt", h.getOrderHalt)
	api.Post("/order_halt", h.postOrderHalt)
}

// orderHaltOf is the dashboard form of the guard state.
func orderHaltOf(halt execution.OrderHalt) *orderHaltStatus {
	return &orderHaltStatus{Halted: halt.Halted, SinceMS: halt.SinceMS, Sent: halt.Sent, Limit: halt.Limit,
		WindowMS: halt.Window.Milliseconds(), Reason: halt.Reason, Restored: halt.Restored}
}

// readOrderHalt reads the order halt of the account the dashboard shows: the embedded account directly, a Hub
// account through the Hub RPC. nil = no execution account is bound or the Hub does not answer.
func (h *apiHandlers) readOrderHalt(ctx context.Context, ledger dashboardLedger) *orderHaltStatus {
	if h.deps.SharedExecution != nil {
		return orderHaltOf(h.deps.SharedExecution.Service().OrderHalt())
	}
	if hub, ok := ledger.Hub.(interface {
		OrderHaltStatus(context.Context, execution.AccountKey) (execution.OrderHalt, error)
	}); ok {
		if halt, err := hub.OrderHaltStatus(ctx, ledger.Account); err == nil {
			return orderHaltOf(halt)
		}
	}
	return nil
}

func (h *apiHandlers) getOrderHalt(c *fiber.Ctx) error {
	return wrapAccount(c, func(account string) error {
		ctx, cancel := h.dashboardContext()
		defer cancel()
		halt := h.readOrderHalt(ctx, h.dashboardLedgerBinding(false))
		if halt == nil {
			return fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
		}
		return c.JSON(fiber.Map{"order_halt": halt, "can_reset": canWriteOps(c, account)})
	})
}

type orderHaltRequest struct {
	Action string `json:"action"`
}

func (h *apiHandlers) postOrderHalt(c *fiber.Ctx) error {
	return wrapAccount(c, func(account string) error {
		if !canWriteOps(c, account) {
			return fiber.NewError(fiber.StatusForbidden, "administrator role required")
		}
		contentType, _, _ := mime.ParseMediaType(c.Get(fiber.HeaderContentType))
		if contentType != fiber.MIMEApplicationJSON || len(c.Body()) > 1024 {
			return fiber.ErrBadRequest
		}
		var req orderHaltRequest
		d := json.NewDecoder(bytes.NewReader(c.Body()))
		d.DisallowUnknownFields()
		if d.Decode(&req) != nil || d.Decode(new(any)) != io.EOF || req.Action != "reset" {
			return fiber.NewError(fiber.StatusBadRequest, "action must be reset")
		}
		// the operator name outlives the request (store record, audit ledger): the request buffer is pooled
		by, _ := c.Locals("user").(string)
		if by == "" {
			by = c.IP()
		}
		by, account = strings.Clone(by), strings.Clone(account)
		ctx, cancel := h.dashboardContext()
		defer cancel()
		ledger := h.dashboardLedgerBinding(false)
		var err error
		switch {
		case h.deps.SharedExecution != nil:
			err = h.deps.SharedExecution.Service().ResetOrderHalt(ctx, by)
		default:
			hub, ok := ledger.Hub.(interface {
				ResetOrderHalt(context.Context, execution.AccountKey, string) error
			})
			if !ok {
				return fiber.NewError(fiber.StatusNotFound, "no execution account is bound")
			}
			err = hub.ResetOrderHalt(ctx, ledger.Account, by)
		}
		if err != nil {
			return fiber.NewError(fiber.StatusBadGateway, "order halt reset failed: "+err.Error())
		}
		h.remote.RecordControlEvent(account, by, "order_halt", "reset")
		return c.JSON(fiber.Map{"ok": true})
	})
}
