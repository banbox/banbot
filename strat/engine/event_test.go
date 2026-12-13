package engine

import (
	"fmt"
	"reflect"
	"testing"
	"time"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	ta "github.com/banbox/banta"
)

func evLabel(e *strat.Event) string {
	switch e.Kind {
	case strat.EvtOrderRejected:
		return fmt.Sprintf("%s:%s", e.Kind, e.Reject.Reason)
	case strat.EvtCorpAction, strat.EvtContractRoll:
		return fmt.Sprintf("%s:%d", e.Kind, e.Corp.Sid)
	case strat.EvtSuspend, strat.EvtResume:
		return e.Kind.String()
	}
	return fmt.Sprintf("%s:%d", e.Kind, e.Day)
}

// feedEvents runs a fake feed of 30m bars of the session-calendar stock through the delivery points the runtime
// calls around a main bar callback, in the given run mode, and returns what the strategy saw.
func feedEvents(t *testing.T, live bool) []string {
	t.Helper()
	_, stock, at := sessionHubCalendar(t)
	var log []string
	st := &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "ev",
		},
		Handlers: strat.Handlers{
			OnEvent: func(s *strat.StratJob, e *strat.Event) {
				if e.Warmup {
					t.Errorf("event %s delivered with Warmup set", e.Kind)
				}
				log = append(log, evLabel(e))
			},
		},
	}
	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	if live {
		coreState.SetMode(core.ModeLive)
	} else {
		coreState.SetMode(core.ModeBacktest)
	}
	job := jobWith(&strat.StratJob{Strat: st, Ins: stock, TimeFrame: "30m", Env: &ta.BarEnv{}}, strat.Runtime{Core: coreState})

	bar := func(start, end, status string, warm bool) {
		b := &orm.DataSeries{Source: "kline", Sid: stock.ID, Ins: stock, TimeFrame: "30m", TimeMS: at(start), EndMS: at(end),
			IsWarmUp: warm, Values: map[string]any{"close": 1.0}}
		if status != "" {
			b.Values["status"] = status
		}
		job.Env.TimeStop = b.EndMS
		Of(job).Eng().BeforeBar(b)
		log = append(log, "bar@"+start[len(start)-5:])
		Of(job).Eng().AfterBar(b)
	}
	bar("2024-03-07 14:30", "2024-03-07 15:00", "", true)
	bar("2024-03-08 09:30", "2024-03-08 10:00", "", false)
	Of(job).Eng().QueueEvent(&strat.Event{Kind: strat.EvtOrderRejected, Reject: &strat.Rejection{Reason: "below_lot"}})
	bar("2024-03-08 10:00", "2024-03-08 10:30", "", false)
	bar("2024-03-08 10:30", "2024-03-08 11:00", "suspended", false)
	bar("2024-03-08 11:00", "2024-03-08 11:30", "", false)
	bar("2024-03-08 14:30", "2024-03-08 15:00", "", false)
	bar("2024-03-11 09:30", "2024-03-11 10:00", "", false)
	return log
}

func TestBarEventsAreDeliveredInOrderAndNeverForWarmup(t *testing.T) {
	want := []string{
		"bar@14:30", // the warm-up bar only advances the tracker
		"day_roll:20240308", "session_open:20240308", "bar@09:30",
		"order_rejected:below_lot", "bar@10:00",
		"suspend", "bar@10:30",
		"resume", "bar@11:00",
		"bar@14:30", "session_close:20240308",
		"day_roll:20240311", "session_open:20240311", "bar@09:30",
	}
	backtest, live := feedEvents(t, false), feedEvents(t, true)
	if !reflect.DeepEqual(backtest, want) {
		t.Fatalf("back-test events:\n got %v\nwant %v", backtest, want)
	}
	if !reflect.DeepEqual(live, backtest) {
		t.Fatalf("live events differ from back-test:\n live %v\n test %v", live, backtest)
	}
}

func TestRoundTheClockMarketHasDayRollsOnly(t *testing.T) {
	var log []string
	job := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "ev",
		},
		Handlers: strat.Handlers{
			OnEvent: func(_ *strat.StratJob, e *strat.Event) { log = append(log, evLabel(e)) },
		},
	},
		Ins: &orm.Instrument{ID: 12, Symbol: "BTC/USDT"}, Env: &ta.BarEnv{}}
	hour := int64(3600_000)
	midnight := time.Date(2024, 3, 8, 0, 0, 0, 0, time.UTC).UnixMilli()
	for i := int64(-2); i < 3; i++ {
		b := &orm.DataSeries{Sid: 12, TimeMS: midnight + i*hour, EndMS: midnight + (i+1)*hour, Values: map[string]any{}}
		job.Env.TimeStop = b.EndMS
		Of(job).Eng().BeforeBar(b)
		Of(job).Eng().AfterBar(b)
	}
	if want := []string{"day_roll:20240307", "day_roll:20240308"}; !reflect.DeepEqual(log, want) {
		t.Fatalf("events %v, want %v", log, want)
	}
}

func TestNoEventCallbackCostsNothing(t *testing.T) {
	job := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "ev",
		},
	}, Ins: &orm.Instrument{ID: 12, Symbol: "BTC/USDT"}, Env: &ta.BarEnv{}}
	b := &orm.DataSeries{Sid: 12, TimeMS: 0, EndMS: 60_000, Values: map[string]any{}}
	Of(job).Eng().BeforeBar(b)
	Of(job).Eng().QueueEvent(&strat.Event{Kind: strat.EvtOrderRejected})
	if Of(job).Eng().QueuedEvents() != 0 {
		t.Fatal("a job without OnEvent must not queue events")
	}
}

func TestApplyAdjEventDeliversCorpActionAndRollAfterRescale(t *testing.T) {
	state := NewState()
	state.EnsureAccount("acc")
	insA := &orm.Instrument{ID: 7, Symbol: "AAA", Scope: "test"}
	insB := &orm.Instrument{ID: 8, Symbol: "BBB", Scope: "test"}
	var seen []string
	var slAtEvent float64
	mk := func(ins *orm.Instrument) *strat.StratJob {
		job := &strat.StratJob{Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				Name: "s",
			},
			Handlers: strat.Handlers{
				OnEvent: func(s *strat.StratJob, e *strat.Event) {
					seen = append(seen, ins.Symbol+"/"+evLabel(e))
					slAtEvent = Of(s).Eng().OrderExtreme(1)
				},
			},
		}, Ins: ins, TimeFrame: "1m", Account: "acc"}
		Of(job).Eng().SetOrderExtreme(1, 90)
		return job
	}
	jobA, jobB := mk(insA), mk(insB)
	state.SetJobMap("acc", strat.Key(insA, "1m"), map[string]*strat.StratJob{"s": jobA})
	state.SetJobMap("acc", strat.Key(insB, "1m"), map[string]*strat.StratJob{"s": jobB})

	state.ApplyAdjEvent(&orm.AdjEvent{Sid: 7, Ins: insA, TimeMS: 1, Kind: orm.AdjEventCorpAction, PriceRatio: 0.5, ShareRatio: 2, LevelRatio: 0.5})
	if want := []string{"AAA/corp_action:7"}; !reflect.DeepEqual(seen, want) || slAtEvent != 45 {
		t.Fatalf("events %v (stop-loss seen %v), want %v after the rescale", seen, slAtEvent, want)
	}
	state.ApplyAdjEvent(&orm.AdjEvent{Sid: 7, Ins: insA, TimeMS: 2, Kind: orm.AdjEventRoll, PriceRatio: 1.1, ShareRatio: 1, LevelRatio: 1.1})
	if want := []string{"AAA/corp_action:7", "AAA/contract_roll:7"}; !reflect.DeepEqual(seen, want) {
		t.Fatalf("events %v, want %v", seen, want)
	}
	// an event absorbed by a warm-up read restates the price space and is not delivered
	state.ApplyAdjEvent(&orm.AdjEvent{Sid: 7, Ins: insA, TimeMS: 3, Kind: orm.AdjEventCorpAction, PriceRatio: 0.5, ShareRatio: 2, LevelRatio: 0.5, Warmup: true})
	if len(seen) != 2 {
		t.Fatalf("warm-up event delivered: %v", seen)
	}
}

func TestRejectionsAreCountedByReasonAndQueuedForTheJob(t *testing.T) {
	state := NewState()
	state.EnsureAccount("acc")
	ins := &orm.Instrument{ID: 7, Symbol: "AAA", Scope: "test"}
	var seen []*strat.Rejection
	job := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "s",
		},
		Handlers: strat.Handlers{
			OnEvent: func(_ *strat.StratJob, e *strat.Event) {
				if e.Kind == strat.EvtOrderRejected {
					seen = append(seen, e.Reject)
				}
			},
		},
	}, Ins: ins, TimeFrame: "1d", Account: "acc", Env: &ta.BarEnv{}}
	state.SetJobMap("acc", strat.Key(ins, "1d"), map[string]*strat.StratJob{"s": job})
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 5, Sid: 7, Symbol: "AAA", Timeframe: "1d", Strategy: "s", EnterTag: "buy", Short: true},
		Enter: &ormo.ExOrder{Amount: 3}, Info: map[string]interface{}{ormo.OdInfoLegalCost: 250.0}}

	state.NotifyOrderRejected("acc", od, "no_short", true)
	state.NotifyOrderRejected("acc", od, "no_short", true)
	state.NotifyOrderRejected("acc", od, "insufficient_funds", true)
	state.NotifyOrderRejected("acc", &ormo.InOutOrder{IOrder: &ormo.IOrder{Sid: 99, Symbol: "ZZZ", Strategy: "s", Timeframe: "1d"}}, "below_lot", false)
	if len(seen) != 0 {
		t.Fatal("rejections are delivered at the next bar, not inside the order manager")
	}
	Of(job).Eng().BeforeBar(&orm.DataSeries{Sid: 7, TimeMS: 0, EndMS: 86400_000, Values: map[string]any{}})
	if len(seen) != 3 || seen[0].Reason != "no_short" || seen[2].Reason != "insufficient_funds" || seen[0].OrderID != 5 ||
		!seen[0].Short || seen[0].Cost != 250 || seen[0].Tag != "buy" {
		t.Fatalf("delivered %+v", seen)
	}
	want := map[string]int{"no_short": 2, "insufficient_funds": 1, "below_lot": 1}
	if got := state.RejectCounts(); !reflect.DeepEqual(got, want) {
		t.Fatalf("RejectCounts %v, want %v", got, want)
	}
	if got := state.RejectCountsBySymbol()["AAA no_short"]; got != 2 {
		t.Fatalf("by symbol: %v", state.RejectCountsBySymbol())
	}
}
