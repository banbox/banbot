package ormo

import (
	"reflect"
	"testing"
)

func planOrder(id int64, exitSymbol string, exitID int64) *InOutOrder {
	od := &InOutOrder{IOrder: &IOrder{ID: id}, Enter: &ExOrder{ID: 11, InoutID: id}}
	if exitSymbol != "" {
		od.Exit = &ExOrder{ID: exitID, InoutID: id, Symbol: exitSymbol}
	}
	return od
}

func TestPlanOrderRows(t *testing.T) {
	main, enter, exit := orderRowOp{leg: legMain}, orderRowOp{leg: legEnter}, orderRowOp{leg: legExit}
	for _, tc := range []struct {
		name string
		od   *InOutOrder
		mark orderPersistMark
		want []orderRowOp
	}{
		{"new order, no exit leg", planOrder(0, "", 0), orderPersistMark{},
			[]orderRowOp{{leg: legMain, add: true}, {leg: legEnter, add: true, linkInout: true}}},
		{"new order with a placeholder exit (no symbol) writes no exit row", func() *InOutOrder {
			od := planOrder(0, "", 0)
			od.Exit = &ExOrder{}
			return od
		}(), orderPersistMark{},
			[]orderRowOp{{leg: legMain, add: true}, {leg: legEnter, add: true, linkInout: true}}},
		{"new order with exit leg", planOrder(0, "BTC/USDT", 0), orderPersistMark{},
			[]orderRowOp{{leg: legMain, add: true}, {leg: legEnter, add: true, linkInout: true}, {leg: legExit, add: true, linkInout: true}}},
		{"stored order, nothing dirty", planOrder(5, "BTC/USDT", 9), orderPersistMark{}, nil},
		{"dirty main only", planOrder(5, "", 0), orderPersistMark{dirtyMain: true}, []orderRowOp{main}},
		{"dirty enter and main keep main first", planOrder(5, "", 0), orderPersistMark{dirtyMain: true, dirtyEnter: true}, []orderRowOp{main, enter}},
		{"dirty exit updates a stored exit row", planOrder(5, "BTC/USDT", 9), orderPersistMark{dirtyExit: true}, []orderRowOp{exit}},
		{"dirty exit adds an exit leg without a row", planOrder(5, "BTC/USDT", 0), orderPersistMark{dirtyExit: true},
			[]orderRowOp{{leg: legExit, add: true}}},
		{"dirty exit without a real exit leg writes nothing", planOrder(5, "", 0), orderPersistMark{dirtyExit: true}, nil},
		{"the plan follows the mark, not the live flags", func() *InOutOrder {
			od := planOrder(5, "", 0)
			od.DirtyMain = true
			return od
		}(), orderPersistMark{}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := tc.od.planOrderRows(tc.mark); !reflect.DeepEqual(got, tc.want) {
				t.Fatalf("plan = %+v, want %+v", got, tc.want)
			}
		})
	}
}

func TestOrderPersistMarkRestores(t *testing.T) {
	od := planOrder(0, "BTC/USDT", 0)
	od.DirtyInfo, od.DirtyMain, od.DirtyEnter, od.DirtyExit = true, true, false, true
	od.Enter.ID, od.Enter.InoutID = 0, 0
	mark := markOrderPersist(od)
	if mark.id != 0 || !mark.dirtyInfo || !mark.dirtyMain || mark.dirtyEnter || !mark.dirtyExit || mark.enterID != 0 || mark.exitInoutID != 0 {
		t.Fatalf("mark = %+v", mark)
	}
	// a failed save leaves ids behind and clears flags: restore puts the order back so it is saved again
	od.ID, od.Enter.ID, od.Enter.InoutID, od.Exit.ID, od.Exit.InoutID = 42, 43, 42, 44, 42
	od.DirtyInfo, od.DirtyMain, od.DirtyEnter, od.DirtyExit = false, false, false, false
	mark.restore(od)
	if od.ID != 0 || od.Enter.ID != 0 || od.Enter.InoutID != 0 || od.Exit.ID != 0 || od.Exit.InoutID != 0 {
		t.Fatalf("ids not restored: %d %+v %+v", od.ID, od.Enter, od.Exit)
	}
	if !od.DirtyInfo || !od.DirtyMain || od.DirtyEnter || !od.DirtyExit {
		t.Fatalf("flags not restored: %v %v %v %v", od.DirtyInfo, od.DirtyMain, od.DirtyEnter, od.DirtyExit)
	}
	// legs that do not exist are skipped
	bare := &InOutOrder{IOrder: &IOrder{ID: 3}}
	markOrderPersist(bare).restore(bare)
	if bare.ID != 3 || bare.Enter != nil || bare.Exit != nil {
		t.Fatalf("bare order changed: %+v", bare)
	}
}
