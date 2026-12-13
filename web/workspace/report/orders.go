package report

import (
	"cmp"
	"os"
	"path/filepath"
	"slices"
	"sync"

	"github.com/banbox/banbot/orm/ormo"
)

// OrderQuery filters and sorts the orders of a backtest. A zero field does not filter.
type OrderQuery struct {
	Symbol, Strategy, EnterTag, ExitTag string
	// StartMS and EndMS keep orders whose holding period overlaps the window.
	StartMS, EndMS int64
	SortField      string
	Descending     bool
}

// OrderPage is a window of the filtered, sorted orders. Indices holds the report directory index
// of each item when it was requested. Next is the offset of the following window, zero at the end.
type OrderPage struct {
	Items   []*ormo.InOutOrder
	Indices []int
	Total   int
	Next    int
}

// OrderCache keeps the orders of the most recently read orders.gob so paging a report does not
// decode it again for every page.
type OrderCache struct {
	mu     sync.Mutex
	path   string
	orders []*ormo.InOutOrder
}

// Load returns a copy of the order slice of a gob file.
func (c *OrderCache) Load(path string) ([]*ormo.InOutOrder, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.path != path {
		orders, err := ormo.LoadOrdersGob(path)
		if err != nil {
			return nil, err
		}
		c.orders, c.path = orders, path
	}
	return slices.Clone(c.orders), nil
}

// Matches reports whether an order passes the query filters.
func (q OrderQuery) Matches(od *ormo.InOutOrder) bool {
	switch {
	case q.Symbol != "" && od.Symbol != q.Symbol,
		q.Strategy != "" && od.Strategy != q.Strategy,
		q.EnterTag != "" && od.EnterTag != q.EnterTag,
		q.ExitTag != "" && od.ExitTag != q.ExitTag,
		q.StartMS > 0 && od.ExitAt < q.StartMS,
		q.EndMS > 0 && od.EnterAt > q.EndMS:
		return false
	}
	return true
}

// fillPrice is the average fill price of an order leg, falling back to the order price.
func fillPrice(leg *ormo.ExOrder) float64 {
	switch {
	case leg == nil:
		return 0
	case leg.Average > 0:
		return leg.Average
	}
	return leg.Price
}

// fillAmount is the filled amount of an order leg, falling back to the order amount.
func fillAmount(leg *ormo.ExOrder) float64 {
	switch {
	case leg == nil:
		return 0
	case leg.Filled > 0:
		return leg.Filled
	}
	return leg.Amount
}

func compareOrders(field string, a, b *ormo.InOutOrder) int {
	switch field {
	case "symbol":
		return cmp.Compare(a.Symbol, b.Symbol)
	case "direction":
		// long sorts before short
		switch {
		case !a.Short && b.Short:
			return -1
		case a.Short && !b.Short:
			return 1
		}
		return 0
	case "leverage":
		return cmp.Compare(a.Leverage, b.Leverage)
	case "enter_tag":
		return cmp.Compare(a.EnterTag, b.EnterTag)
	case "enter_price":
		return cmp.Compare(fillPrice(a.Enter), fillPrice(b.Enter))
	case "enter_amount":
		return cmp.Compare(fillAmount(a.Enter), fillAmount(b.Enter))
	case "exit_at":
		return cmp.Compare(a.ExitAt, b.ExitAt)
	case "exit_tag":
		return cmp.Compare(a.ExitTag, b.ExitTag)
	case "exit_price":
		return cmp.Compare(fillPrice(a.Exit), fillPrice(b.Exit))
	case "exit_amount":
		return cmp.Compare(fillAmount(a.Exit), fillAmount(b.Exit))
	case "profit":
		return cmp.Compare(a.Profit, b.Profit)
	}
	// enter_at and unknown fields sort by entry time
	return cmp.Compare(a.EnterAt, b.EnterAt)
}

// Filter keeps the orders that pass the query, in input order.
func (q OrderQuery) Filter(all []*ormo.InOutOrder) []*ormo.InOutOrder {
	orders := make([]*ormo.InOutOrder, 0, len(all)/10)
	for _, od := range all {
		if q.Matches(od) {
			orders = append(orders, od)
		}
	}
	return orders
}

// Sort orders the slice by the query's sort field; no field keeps the input order.
func (q OrderQuery) Sort(orders []*ormo.InOutOrder) {
	if q.SortField == "" {
		return
	}
	slices.SortFunc(orders, func(a, b *ormo.InOutOrder) int {
		c := compareOrders(q.SortField, a, b)
		if q.Descending {
			return -c
		}
		return c
	})
}

// Window cuts the orders[offset:offset+limit] page and reports where the next one starts.
func Window(orders []*ormo.InOutOrder, offset, limit int) (items []*ormo.InOutOrder, next int) {
	if offset >= len(orders) {
		return []*ormo.InOutOrder{}, 0
	}
	end := min(offset+limit, len(orders))
	if end < len(orders) {
		next = end
	}
	return orders[offset:end], next
}

// loadOrders reads the orders of every report directory of a task. A missing orders.gob is an
// error unless the task has several report directories, where it only means that one produced none.
// With indexed set the report directory index of each order is returned.
func loadOrders(cache *OrderCache, dirs []string, indexed bool) ([]*ormo.InOutOrder, map[*ormo.InOutOrder]int, error) {
	var all []*ormo.InOutOrder
	var index map[*ormo.InOutOrder]int
	if indexed {
		index = make(map[*ormo.InOutOrder]int)
	}
	for i, dir := range dirs {
		path := filepath.Join(dir, "orders.gob")
		if _, err := os.Stat(path); err != nil {
			if os.IsNotExist(err) && len(dirs) > 1 {
				continue
			}
			return nil, nil, err
		}
		cached, err := cache.Load(path)
		if err != nil {
			return nil, nil, err
		}
		all = append(all, cached...)
		for _, od := range cached {
			if index != nil {
				index[od] = i
			}
		}
	}
	return all, index, nil
}
