package trader

import (
	"slices"
	"strconv"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
)

func TestClosedBarOrderCacheMatchesFreshSort(t *testing.T) {
	mgr := setupLocalCleanupTest(t, true, false)
	trader := &Trader{runtime: mgr.ExecutionDeps()}
	order := func(id, enterMS int64) *ormo.InOutOrder {
		return &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, EnterAt: enterMS}}
	}
	open := map[int64]*ormo.InOutOrder{1: order(1, 10), 2: order(2, 20), 3: order(3, 20)}
	var previous []*ormo.InOutOrder
	check := func(step string, wantReuse bool) {
		t.Helper()
		before := slices.Clone(previous)
		got := trader.closedBarOpenOrders(open, mgr)
		if want := orders.ExecutionOpenOrders(open, trader.runtime); !slices.Equal(got, want) {
			t.Fatalf("%s: cached order differs from a fresh sort", step)
		}
		if reused := len(previous) > 0 && len(got) > 0 && &previous[0] == &got[0]; reused != wantReuse {
			t.Fatalf("%s: reused = %v, want %v", step, reused, wantReuse)
		}
		if !slices.Equal(previous, before) || cap(got) != len(got) {
			t.Fatalf("%s: an earlier snapshot can be overwritten", step)
		}
		previous = got
	}
	check("first", false)
	check("unchanged", true)
	open[1].Enter = &ormo.ExOrder{UpdateAt: 30}
	check("sort key moved", false)
	open[3] = order(3, 20)
	check("order replaced under the same id", false)
	open[5] = order(5, 5)
	check("order added", false)
	delete(open, 5)
	check("order removed", false)
	delete(open, 3)
	open[4] = order(4, 25)
	check("same length, other members", false)
	check("unchanged again", true)
	clear(open)
	check("empty", false)
}

func BenchmarkClosedBarOpenOrders(b *testing.B) {
	for _, size := range []int{16, 256} {
		open := make(map[int64]*ormo.InOutOrder, size)
		for id := range int64(size) {
			open[id+1] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id + 1, EnterAt: id * 7 % int64(size)}}
		}
		mgr := &orders.SimBroker{}
		trader := &Trader{runtime: &biz.RuntimeDeps{
			Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(core.ModeBacktest))},
		}}
		b.Run("sort/"+strconv.Itoa(size), func(b *testing.B) {
			for b.Loop() {
				orders.ExecutionOpenOrders(open, trader.runtime)
			}
		})
		b.Run("cached/"+strconv.Itoa(size), func(b *testing.B) {
			for b.Loop() {
				trader.closedBarOpenOrders(open, mgr)
			}
		})
	}
}
