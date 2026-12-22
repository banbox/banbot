package portfolio

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

func TestEntrySpanIgnoresQueryOrder(t *testing.T) {
	order := func(status, enterMS int64) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{Status: status}, Enter: &ormo.ExOrder{UpdateAt: enterMS, Filled: 1}}
	}
	// the order list is returned newest first; an order that never entered does not count
	first, last := entrySpan([]*ormo.InOutOrder{
		order(ormo.InOutStatusFullExit, 3000), order(ormo.InOutStatusInit, 9000), order(ormo.InOutStatusFullEnter, 1000),
	})
	if first != 1000 || last != 3000 {
		t.Fatalf("span = %d, %d, want 1000, 3000", first, last)
	}
	if first, last = entrySpan(nil); first != 0 || last != 0 {
		t.Fatalf("empty span = %d, %d", first, last)
	}
}
