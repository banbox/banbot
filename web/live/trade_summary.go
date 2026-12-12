package live

import (
	"github.com/banbox/banbot/orm/ormo"
)

const maxSummaryOrders = 10000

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
