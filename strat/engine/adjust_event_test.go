package engine

import (
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
)

func adjTestBar(ins *orm.Instrument, tf string, ms int64, closeVal float64) *orm.DataSeries {
	return &orm.DataSeries{Source: orm.SeriesSourceKline, Sid: ins.ID, Ins: ins, TimeMS: ms, EndMS: ms + 60_000,
		TimeFrame: tf, Closed: true, Values: map[string]any{"open": closeVal, "high": closeVal, "low": closeVal,
			"close": closeVal, "volume": 1.0}}
}

func TestApplyAdjEventRescalesOnlyTheAffectedInstrument(t *testing.T) {
	state := NewState()
	orders := ormo.NewOrderState()
	state.BindRuntimeOrders(orders)
	state.EnsureAccount("acc")
	insA := &orm.Instrument{ID: 7, Symbol: "AAA", Scope: "test"}
	insB := &orm.Instrument{ID: 8, Symbol: "BBB", Scope: "test"}

	held := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 1, Sid: 7, Symbol: "AAA", InitPrice: 100, Status: ormo.InOutStatusFullEnter},
		Enter:  &ormo.ExOrder{Price: 100, Average: 100, Amount: 10, Filled: 10, Status: ormo.OdStatusClosed},
		Info:   map[string]interface{}{ormo.OdInfoStopLoss: &ormo.TriggerState{ExitTrigger: &ormo.ExitTrigger{Price: 90}}},
	}
	// an open order of the instrument that no job references
	orphan := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 2, Sid: 7, Symbol: "AAA", Stop: 120, InitPrice: 118, Status: ormo.InOutStatusInit},
		Enter:  &ormo.ExOrder{Price: 118, Amount: 5, Status: ormo.OdStatusInit},
	}
	other := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 3, Sid: 8, Symbol: "BBB", Stop: 120, InitPrice: 118, Status: ormo.InOutStatusInit},
		Enter:  &ormo.ExOrder{Price: 118, Amount: 5, Status: ormo.OdStatusInit},
	}
	open, lock := orders.GetOpenODs("acc")
	lock.Lock()
	open[1], open[2], open[3] = held, orphan, other
	lock.Unlock()

	jobA := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "s",
		},
	}, Ins: insA, TimeFrame: "1m", Account: "acc"}
	Of(jobA).Eng().SetOrderExtreme(1, 104)
	Of(jobA).SetProjectedOrders([]*ormo.InOutOrder{held}, nil)
	Of(jobA).SetRequests([]*strat.EnterReq{{Limit: 99, Stop: 101, StopLoss: 95, StopLossVal: 4, StopLossLimit: 94, TakeProfit: 110,
		TakeProfitVal: 11, TakeProfitLimit: 111, ActivationPrice: 105, Amount: 3, LegalCost: 300, StopLossRate: 0.5,
		TakeProfits: []strat.TakeProfitTarget{{Price: 108, Val: 9, Limit: 107, Rate: 0.02, ExitRate: 0.5}}}},
		[]*strat.ExitReq{{Limit: 130, Amount: 2}})
	jobB := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "s",
		},
	}, Ins: insB, TimeFrame: "1m", Account: "acc"}
	Of(jobB).Eng().SetOrderExtreme(2, 90)
	Of(jobB).SetProjectedOrders(nil, []*ormo.InOutOrder{other})
	// jobB also watches AAA on another timeframe (an informative subscription)
	for _, ms := range []int64{0, 60_000} {
		jobA.DataHub = hubWith(jobA.DataHub, adjTestBar(insA, "1m", ms, 100))
		jobB.DataHub = hubWith(jobB.DataHub, adjTestBar(insA, "1m", ms, 100))
		jobB.DataHub = hubWith(jobB.DataHub, adjTestBar(insB, "1m", ms, 50))
	}
	state.SetJobMap("acc", strat.Key(insA, "1m"), map[string]*strat.StratJob{"s": jobA})
	state.SetJobMap("acc", strat.Key(insB, "1m"), map[string]*strat.StratJob{"s": jobB})

	var seen []*orm.AdjEvent
	state.AddAdjEventSub(func(evt *orm.AdjEvent) {
		// observers run after the rescale
		if got := Of(jobA).Eng().OrderExtreme(1); got != 52 {
			t.Errorf("observer ran before the rescale: %v", got)
		}
		seen = append(seen, evt)
	})
	evt := &orm.AdjEvent{Sid: 7, Ins: insA, TimeMS: 120_000, Kind: orm.AdjEventCorpAction, PrevFactor: 1, Factor: 2,
		PriceRatio: 0.5, ShareRatio: 2, LevelRatio: 0.5, Mode: orm.AdjModePre, Replayed: true}
	state.ApplyAdjEvent(evt)

	if len(seen) != 1 || seen[0] != evt {
		t.Fatalf("observer calls: %v", seen)
	}
	if got := Of(jobA).Eng().OrderExtreme(1); got != 52 {
		t.Fatalf("tracked best price: %v", got)
	}
	req := Of(jobA).ExecutionSnapshot().Entrys[0]
	if req.Limit != 49.5 || req.Stop != 50.5 || req.StopLoss != 47.5 || req.StopLossVal != 2 || req.StopLossLimit != 47 ||
		req.TakeProfit != 55 || req.TakeProfitVal != 5.5 || req.TakeProfitLimit != 55.5 || req.ActivationPrice != 52.5 {
		t.Fatalf("entry request prices: %+v", req)
	}
	// quantities, costs and rates are not price levels
	if req.Amount != 3 || req.LegalCost != 300 || req.StopLossRate != 0.5 || Of(jobA).ExecutionSnapshot().Exits[0].Amount != 2 {
		t.Fatalf("quantities changed: %+v %+v", req, Of(jobA).ExecutionSnapshot().Exits[0])
	}
	if tp := req.TakeProfits[0]; tp.Price != 54 || tp.Val != 4.5 || tp.Limit != 53.5 || tp.Rate != 0.02 || tp.ExitRate != 0.5 {
		t.Fatalf("ladder: %+v", tp)
	}
	if Of(jobA).ExecutionSnapshot().Exits[0].Limit != 65 {
		t.Fatalf("exit request: %+v", Of(jobA).ExecutionSnapshot().Exits[0])
	}
	// the order shared by the job and the open-order registry is rescaled exactly once
	if held.GetStopLoss().Price != 45 || held.Enter.Average != 100 || held.Enter.Filled != 10 || held.InitPrice != 100 {
		t.Fatalf("held order: sl=%v enter=%+v", held.GetStopLoss().Price, held.Enter)
	}
	if orphan.Stop != 60 || orphan.Enter.Price != 59 || orphan.Enter.Amount != 5 {
		t.Fatalf("open order outside jobs: %+v %+v", orphan.IOrder, orphan.Enter)
	}
	// other instruments keep their levels
	if Of(jobB).Eng().OrderExtreme(2) != 90 || other.Stop != 120 || other.Enter.Price != 118 {
		t.Fatalf("unrelated instrument changed: %v %+v", Of(jobB).Eng().OrderExtreme(2), other.IOrder)
	}
	// DataHub views of the instrument are cleared in every job, views of other instruments are kept
	for name, hub := range map[string]*strat.DataHub{"jobA": jobA.DataHub, "jobB": jobB.DataHub} {
		view := hub.Get("1m", orm.SeriesSourceKline, 7)
		if view == nil || view.DoneMS != 0 || view.Series("close") != nil {
			t.Fatalf("%s: view of the adjusted instrument not reset: %+v", name, view)
		}
	}
	keep := jobB.DataHub.Get("1m", orm.SeriesSourceKline, 8)
	if keep.DoneMS == 0 || keep.Series("close") == nil || keep.Series("close").Len() != 2 {
		t.Fatalf("view of another instrument was reset")
	}
	// a replayed (older) bar is accepted again and rebuilds the series
	jobA.DataHub.Set(adjTestBar(insA, "1m", 0, 50))
	if view := jobA.DataHub.Get("1m", orm.SeriesSourceKline, 7); view.Series("close") == nil || view.Series("close").Get(0) != 50 {
		t.Fatalf("replayed bar not accepted after reset")
	}

	// post mode: the price space does not move, so nothing is rescaled and views are kept
	state.ApplyAdjEvent(&orm.AdjEvent{Sid: 7, Ins: insA, TimeMS: 180_000, PriceRatio: 0.5, ShareRatio: 2, LevelRatio: 1,
		Mode: orm.AdjModePost})
	if got := Of(jobA).Eng().OrderExtreme(1); got != 52 || len(seen) != 2 {
		t.Fatalf("post mode must only notify: %v %d", got, len(seen))
	}
	if view := jobA.DataHub.Get("1m", orm.SeriesSourceKline, 7); view.DoneMS == 0 {
		t.Fatalf("views must be kept without a replay")
	}
}

func hubWith(hub *strat.DataHub, evt *orm.DataSeries) *strat.DataHub {
	if hub == nil {
		hub = strat.NewDataHub()
	}
	hub.Set(evt)
	return hub
}
