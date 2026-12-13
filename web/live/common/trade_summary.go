package common

import (
	"context"

	"github.com/banbox/banbot/orm/ormo"
)

const MaxSummaryOrders = 10000

func (h *Core) TradeSummaryOrders(ctx context.Context, args ormo.GetOrdersArgs) ([]*ormo.InOutOrder, error) {
	query, conn, err := h.OrderConn(false)
	if err != nil {
		return nil, err
	}
	defer conn.Close()
	orders, err := query.GetOrders(ctx, args)
	if err != nil {
		return nil, err
	}
	return orders, nil
}
