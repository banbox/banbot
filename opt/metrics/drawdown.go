package metrics

import (
	"sort"

	"github.com/banbox/banbot/core"
)

// TopDrawdowns sorts the drawdown intervals by depth (deepest first) and keeps the n deepest.
func TopDrawdowns(items []*core.TimeValueRange, n int) []*core.TimeValueRange {
	sort.Slice(items, func(i, j int) bool { return items[i].ValueChg < items[j].ValueChg })
	if len(items) > n {
		items = items[:n]
	}
	return items
}
