package ormo

import "testing"

func TestRescalePriceLevelsScalesPendingLevelsOnly(t *testing.T) {
	od := &InOutOrder{
		IOrder: &IOrder{ID: 1, Sid: 7, Symbol: "X", Stop: 110, InitPrice: 100, Status: InOutStatusInit},
		Enter:  &ExOrder{Price: 100, Average: 0, Amount: 10, Status: OdStatusInit},
		Info: map[string]interface{}{
			OdInfoStopLoss: &TriggerState{ExitTrigger: &ExitTrigger{Price: 90, Limit: 89}, Range: 10,
				Old: &ExitTrigger{Price: 88}},
			OdInfoTakeProfit: &TriggerState{ExitTrigger: &ExitTrigger{Price: 120}, Range: 20},
			OdInfoTakeProfits: &TPLadderState{Rungs: []*TPLadderRung{
				{Price: 110, Limit: 109, Val: 10, Rate: 0.1, ExitRate: 0.5},
				{Price: 130, Done: true},
			}},
			OdInfoActivePrice:  105.0,
			OdInfoTrailingBest: 108.0,
			OdInfoCallbackPct:  2.0,
		},
	}
	if !od.RescalePriceLevels(0.5) {
		t.Fatalf("levels must change")
	}
	if od.Stop != 55 || od.InitPrice != 50 || od.Enter.Price != 50 || od.Enter.Amount != 10 {
		t.Fatalf("pending entry: stop=%v init=%v price=%v amount=%v", od.Stop, od.InitPrice, od.Enter.Price, od.Enter.Amount)
	}
	sl, tp := od.GetStopLoss(), od.GetTakeProfit()
	if sl.Price != 45 || sl.Limit != 44.5 || sl.Range != 5 || sl.Old.Price != 44 || tp.Price != 60 || tp.Range != 10 {
		t.Fatalf("triggers: %+v %+v %+v %+v", sl.ExitTrigger, sl, tp.ExitTrigger, tp)
	}
	rungs := od.GetTakeProfits().Rungs
	if rungs[0].Price != 55 || rungs[0].Limit != 54.5 || rungs[0].Val != 5 || rungs[0].Rate != 0.1 || rungs[0].ExitRate != 0.5 {
		t.Fatalf("ladder rung: %+v", rungs[0])
	}
	if rungs[1].Price != 130 {
		t.Fatalf("a completed rung is history: %+v", rungs[1])
	}
	if od.GetInfoFloat64(OdInfoActivePrice) != 52.5 || od.GetInfoFloat64(OdInfoTrailingBest) != 54 ||
		od.GetInfoFloat64(OdInfoCallbackPct) != 2 {
		t.Fatalf("trailing: %v", od.Info)
	}
	if !od.DirtyMain || !od.DirtyEnter || !od.DirtyInfo || od.DirtyExit {
		t.Fatalf("dirty flags: %v %v %v %v", od.DirtyMain, od.DirtyEnter, od.DirtyInfo, od.DirtyExit)
	}
}

func TestRescalePriceLevelsLeavesFillsAlone(t *testing.T) {
	od := &InOutOrder{
		IOrder: &IOrder{ID: 2, Sid: 7, Stop: 110, InitPrice: 100, QuoteCost: 1000, Status: InOutStatusFullEnter},
		Enter:  &ExOrder{Price: 100, Average: 100, Amount: 10, Filled: 10, Status: OdStatusClosed},
		Exit:   &ExOrder{Price: 120, Amount: 10, Status: OdStatusInit},
		Info:   map[string]interface{}{OdInfoStopLoss: &TriggerState{ExitTrigger: &ExitTrigger{Price: 90}, Range: 10}},
	}
	if !od.RescalePriceLevels(0.5) {
		t.Fatalf("exit levels must change")
	}
	// the filled entry is the ledger's to restate: nothing of it moves here
	if od.Stop != 110 || od.InitPrice != 100 || od.Enter.Price != 100 || od.Enter.Average != 100 ||
		od.Enter.Filled != 10 || od.QuoteCost != 1000 || od.DirtyEnter {
		t.Fatalf("filled entry changed: %+v %+v", od.IOrder, od.Enter)
	}
	if od.Exit.Price != 60 || od.Exit.Amount != 10 || od.GetStopLoss().Price != 45 || od.GetStopLoss().Range != 5 {
		t.Fatalf("pending exit levels: %+v %+v", od.Exit, od.GetStopLoss())
	}
	od.Exit.Status = OdStatusClosed
	od.Info = map[string]interface{}{}
	od.DirtyExit, od.DirtyInfo = false, false
	if od.RescalePriceLevels(0.5) || od.Exit.Price != 60 {
		t.Fatalf("a closed order has no levels left")
	}
	for _, ratio := range []float64{1, 0, -2} {
		if od.RescalePriceLevels(ratio) {
			t.Fatalf("ratio %v must be a no-op", ratio)
		}
	}
	var none *InOutOrder
	if none.RescalePriceLevels(2) {
		t.Fatalf("nil order")
	}
}
