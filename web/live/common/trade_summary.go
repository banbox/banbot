package common

import (
	"github.com/banbox/banbot/orm/ormo"
)

const MaxSummaryOrders = 10000

func (h *Core) TradeSummaryOrders(args ormo.GetOrdersArgs) ([]*ormo.InOutOrder, error) {
	query, conn, err := h.OrderConn(false)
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
