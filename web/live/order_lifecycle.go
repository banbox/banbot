package live

import (
	"context"
	"database/sql"
	"errors"
	"strconv"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/gofiber/fiber/v2"
)

func (h *apiHandlers) getOrderLifecycle(c *fiber.Ctx) error {
	if _, authenticated := c.Locals("accounts").(map[string]string); !authenticated {
		return fiber.ErrUnauthorized
	}
	return h.withStatusAccount(c, func(account string) error {
		id, err := strconv.ParseInt(c.Query("id"), 10, 64)
		if err != nil || id <= 0 {
			return fiber.NewError(fiber.StatusBadRequest, "invalid order ID")
		}
		if h.deps.Trading == nil {
			return fiber.ErrNotFound
		}
		manager, ok := h.deps.Trading.OrderManager(account).(*biz.HubOrderMgr)
		if !ok || manager == nil {
			return fiber.ErrNotFound
		}
		ctx, cancel := context.WithTimeout(c.UserContext(), execution.OrderLifecycleTimeout)
		defer cancel()
		order, lot, archiveKey, err := h.lookupLifecycleOrder(ctx, account, id)
		if err != nil {
			return err
		}
		result, err := manager.ReadOrderLifecycle(ctx, order, lot, archiveKey)
		switch {
		case errors.Is(err, execution.ErrOrderLifecycleUnavailable):
			return fiber.ErrNotFound
		case errors.Is(err, execution.ErrOrderLifecycleLimit):
			return fiber.NewError(fiber.StatusUnprocessableEntity, "order lifecycle exceeds event limit")
		case err != nil:
			return fiber.NewError(fiber.StatusServiceUnavailable, "order lifecycle unavailable")
		}
		return c.JSON(result)
	})
}

func (h *apiHandlers) lookupLifecycleOrder(ctx context.Context, account string, id int64) (ormo.IOrder, string, string, error) {
	open, lock := h.openOrders(account)
	if lock != nil {
		lock.Lock()
		od := open[id]
		if od != nil && od.IOrder != nil && od.ID == id && od.Status < ormo.InOutStatusFullExit {
			order := *od.IOrder
			lot, _ := od.Info["shared_lot"].(string)
			lock.Unlock()
			return order, lot, "", nil
		}
		lock.Unlock()
	}
	taskID := h.taskID(account)
	if taskID <= 0 {
		return ormo.IOrder{}, "", "", fiber.ErrNotFound
	}
	sess, conn, openErr := h.orderConn(false)
	if openErr != nil {
		return ormo.IOrder{}, "", "", fiber.NewError(fiber.StatusServiceUnavailable, "order history unavailable")
	}
	defer conn.Close()
	order, err := sess.GetIOrder(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return ormo.IOrder{}, "", "", fiber.ErrNotFound
	}
	if err != nil {
		return ormo.IOrder{}, "", "", fiber.NewError(fiber.StatusServiceUnavailable, "order history unavailable")
	}
	if order.TaskID != taskID || order.Status != ormo.InOutStatusFullExit {
		return ormo.IOrder{}, "", "", fiber.ErrNotFound
	}
	archived := ormo.InOutOrder{IOrder: order}
	return *order, archived.GetInfoString("shared_lot"), archived.GetInfoString(ormo.OdInfoArchiveKey), nil
}
