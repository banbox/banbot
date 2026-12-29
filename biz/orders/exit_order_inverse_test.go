package orders

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// The order of closing is by the value held, which for an inverse contract is contracts x face / price in the
// settlement coin, not contracts x price.
func TestCompareExitOpenOrdersInverse(t *testing.T) {
	order := func(id int64, contracts, price float64) *ormo.InOutOrder {
		od := &ormo.InOutOrder{
			IOrder: &ormo.IOrder{ID: id, InitPrice: price},
			Enter:  &ormo.ExOrder{Amount: contracts, Filled: contracts},
		}
		od.SetLedger(&ormo.OrderLedger{Currency: "BTC", Multiplier: 100, Inverse: true})
		return od
	}
	for name, c := range map[string]struct{ small, big *ormo.InOutOrder }{
		// 0.25 BTC against 0.5 BTC, though contracts x price says the opposite
		"price": {order(2, 150, 60000), order(1, 100, 20000)},
		// below a cent of the coin the values still differ
		"precision": {order(2, 1, 100000), order(1, 3, 100000)},
	} {
		if got := CompareExitOpenOrders(c.small, c.big, false); got >= 0 {
			t.Errorf("%s: smaller position must close first, got %d", name, got)
		}
		if got := CompareExitOpenOrders(c.small, c.big, true); got <= 0 {
			t.Errorf("%s: take-profit takes the bigger position first, got %d", name, got)
		}
	}
}
