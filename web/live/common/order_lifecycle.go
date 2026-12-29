package common

import (
	"context"
	"database/sql"
	"errors"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/gofiber/fiber/v2"
)

func (h *Core) LookupLifecycleOrder(ctx context.Context, account string, id int64) (ormo.IOrder, string, string, error) {
	open, lock := h.OpenOrders(account)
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
	taskID := h.TaskID(account)
	if taskID <= 0 {
		return ormo.IOrder{}, "", "", fiber.ErrNotFound
	}
	sess, conn, openErr := h.OrderConn(false)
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
	archived := ormo.InOutOrder{IOrder: order}
	owner := ormo.ArchiveKeyAccount(archived.GetInfoString(ormo.OdInfoArchiveKey))
	// the account's own orders of the task it did not get (ormo.TaskOwner.EarlierTask) are part of its history
	earlier := h.Deps.Orders.GetTask(account).Owner().EarlierTask
	inHistory := order.TaskID == taskID || earlier > 0 && order.TaskID == earlier && owner == account
	if !inHistory || order.Status != ormo.InOutStatusFullExit {
		return ormo.IOrder{}, "", "", fiber.ErrNotFound
	}
	if h.HistoryShared() && owner != "" && owner != account {
		return ormo.IOrder{}, "", "", fiber.ErrNotFound
	}
	return *order, archived.GetInfoString("shared_lot"), archived.GetInfoString(ormo.OdInfoArchiveKey), nil
}
