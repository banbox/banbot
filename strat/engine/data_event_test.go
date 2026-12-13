package engine

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

func TestRouteDataSelectsOneHandler(t *testing.T) {
	called := ""
	handler := strat.RouteData(strat.DataHandlers{
		Main:   func(_ *strat.StratJob, _ *strat.DataEvent) { called += "main" },
		Info:   func(_ *strat.StratJob, _ *strat.DataEvent) { called += "info" },
		Custom: func(_ *strat.StratJob, _ *strat.DataEvent) { called += "custom" },
	})
	for role, want := range map[strat.DataRole]string{
		strat.DataRoleMain: "main", strat.DataRoleInfo: "info", strat.DataRoleCustom: "custom",
	} {
		called = ""
		handler(nil, &strat.DataEvent{Role: role})
		if called != want {
			t.Fatalf("role %v called %q, want %q", role, called, want)
		}
	}
}

func TestDataRoleHelpers(t *testing.T) {
	tests := []struct {
		role      strat.DataRole
		wantMain  bool
		wantKline bool
	}{
		{strat.DataRoleMain, true, true},
		{strat.DataRoleInfo, false, true},
		{strat.DataRoleCustom, false, false},
	}
	for _, test := range tests {
		event := strat.DataEvent{Role: test.role}
		if event.IsMain() != test.wantMain || event.IsKline() != test.wantKline {
			t.Fatalf("role %v: IsMain=%v IsKline=%v", test.role, event.IsMain(), event.IsKline())
		}
	}
}

// OnBar is sugar for the main K-line: with both handlers set, main goes to OnBar and everything else to OnData.
func TestOnBarAndOnDataShareOneStrategy(t *testing.T) {
	var got []string
	job := &strat.StratJob{Ins: &orm.Instrument{ID: 1, Symbol: "BTC/USDT"}, Strat: &strat.TradeStrat{Handlers: strat.Handlers{
		OnBar:  func(*strat.StratJob) { got = append(got, "bar") },
		OnData: func(_ *strat.StratJob, ev *strat.DataEvent) { got = append(got, fmt.Sprint("data:", ev.Role)) },
	}}}
	Of(job).Eng().DeliverMain(nil)
	Of(job).Eng().DeliverData(strat.DataRoleInfo, nil, job.Ins, nil)
	Of(job).Eng().DeliverData(strat.DataRoleCustom, nil, job.Ins, nil)
	Of(job).OnWsDepth(&banexg.OrderBook{})
	Of(job).OnWsTrades("BTC/USDT", []*banexg.Trade{{}})
	Of(job).OnWsSeries(job.Ins, &orm.DataSeries{}, nil)
	want := fmt.Sprint([]string{"bar", "data:2", "data:3", "data:6", "data:5", "data:7"})
	if fmt.Sprint(got) != want {
		t.Fatalf("delivery order %v, want %v", got, want)
	}
	only := &strat.StratJob{Strat: &strat.TradeStrat{Handlers: strat.Handlers{OnData: func(_ *strat.StratJob, ev *strat.DataEvent) { got = append(got, "only:"+fmt.Sprint(ev.Role)) }}}}
	got = nil
	Of(only).Eng().DeliverMain(nil)
	if fmt.Sprint(got) != "[only:1]" {
		t.Fatalf("OnData alone must receive the main event: %v", got)
	}
}

func TestDataEventReusedPerJob(t *testing.T) {
	job := &strat.StratJob{Ins: &orm.Instrument{ID: 1}, Strat: &strat.TradeStrat{Handlers: strat.Handlers{OnData: func(*strat.StratJob, *strat.DataEvent) {}}}}
	a := Of(job).Eng().NewEvent(strat.DataRoleMain, nil, job.Ins, nil)
	a.Trades = []*banexg.Trade{{}}
	b := Of(job).Eng().NewEvent(strat.DataRoleInfo, nil, job.Ins, nil)
	if a != b || b.Trades != nil || b.Role != strat.DataRoleInfo {
		t.Fatal("the job event must be one reused value, reset per delivery")
	}
}
