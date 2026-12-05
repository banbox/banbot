package live

import (
	"strings"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/web/base"
	"github.com/gofiber/fiber/v2"
)

const maxSummaryOrders = 10000

func (h *apiHandlers) getTradeSummary(c *fiber.Ctx) error {
	if _, authenticated := c.Locals("accounts").(map[string]string); !authenticated {
		return fiber.ErrUnauthorized
	}
	var args botOrderArgs
	if err := base.VerifyArg(c, &args, base.ArgQuery); err != nil {
		return err
	}
	return h.withStatusAccount(c, func(account string) error {
		taskID := h.taskID(account)
		if taskID <= 0 {
			return c.JSON(fiber.Map{"data": ormo.SummarizeTrades(nil)})
		}
		query := ormo.GetOrdersArgs{
			TaskID: taskID, Status: 2, Limit: maxSummaryOrders + 1,
			Strategy: args.Strategy, EnterTag: args.EnterTag, ExitTag: args.ExitTag,
			CloseAfter: args.StartMs, CloseBefore: args.StopMs, TimeFrame: args.TimeFrame,
		}
		if args.Symbols != "" {
			query.Pairs = strings.Split(args.Symbols, ",")
		}
		switch args.Dirt {
		case "short":
			query.Dirt = core.OdDirtShort
		case "long":
			query.Dirt = core.OdDirtLong
		}
		orders, err := h.tradeSummaryOrders(query)
		if err != nil {
			return err
		}
		if len(orders) > maxSummaryOrders {
			return fiber.NewError(fiber.StatusUnprocessableEntity, "narrow the date range to at most 10000 closed orders")
		}
		return c.JSON(fiber.Map{"data": ormo.SummarizeTrades(orders)})
	})
}

func (h *apiHandlers) tradeSummaryOrders(args ormo.GetOrdersArgs) ([]*ormo.InOutOrder, error) {
	query, conn, err := h.orderConn(false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	orders, err := query.GetOrders(args)
	if err != nil {
		return nil, err
	}
	return orders, nil
}
