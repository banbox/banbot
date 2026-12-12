package live

import (
	"context"
	"database/sql"
	"errors"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/gofiber/fiber/v2"
)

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
