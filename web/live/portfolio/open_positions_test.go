package portfolio

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

func TestOpenPositionsSkipsClosedAndUnfilledOrders(t *testing.T) {
	table := map[int64]*ormo.InOutOrder{}
	for id, status := range []int64{ormo.InOutStatusInit, ormo.InOutStatusPartEnter, ormo.InOutStatusFullEnter,
		ormo.InOutStatusPartExit, ormo.InOutStatusFullExit, ormo.InOutStatusDelete} {
		table[int64(id)] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: int64(id), Status: status}}
	}
	got := openPositions(table)
	if len(got) != 3 {
		t.Fatalf("open positions = %d, want 3 (part enter, full enter, part exit)", len(got))
	}
	for _, od := range got {
		if od == table[od.ID] {
			t.Errorf("order %d is not a copy: marking it would change the live order", od.ID)
		}
	}
}
