package trader

import (
	"github.com/banbox/banbot/biz/account"
	orderspkg "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/orm/ormo"
)

// closedBarOpenOrders is executionOpenOrders for the closed-bar loop, which asks for the account's open orders on
// every K-line of every symbol. Local backtests reuse the previous result while it still equals a fresh sort. The
// returned slice is shared between calls and must not be modified. The caller holds the open-order lock.
func (t *Trader) closedBarOpenOrders(orders map[int64]*ormo.InOutOrder, bars account.BarObserver) []*ormo.InOutOrder {
	if bars == nil || !orderspkg.OrderedBacktestFor(t.runtime) {
		return orderspkg.ExecutionOpenOrders(orders, t.runtime)
	}
	return bars.CachedOpenOrders(orders)
}
