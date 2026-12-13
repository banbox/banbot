package strat

import (
	"fmt"
	"testing"

	"github.com/banbox/banbot/orm"
	"github.com/banbox/banexg"
)

func TestRouteDataSelectsOneHandler(t *testing.T) {
	called := ""
	handler := RouteData(DataHandlers{
		Main:   func(_ *StratJob, _ *DataEvent) { called += "main" },
		Info:   func(_ *StratJob, _ *DataEvent) { called += "info" },
		Custom: func(_ *StratJob, _ *DataEvent) { called += "custom" },
	})
	for role, want := range map[DataRole]string{
		DataRoleMain: "main", DataRoleInfo: "info", DataRoleCustom: "custom",
	} {
		called = ""
		handler(nil, &DataEvent{Role: role})
		if called != want {
			t.Fatalf("role %v called %q, want %q", role, called, want)
		}
	}
}

func TestDataRoleHelpers(t *testing.T) {
	tests := []struct {
		role      DataRole
		wantMain  bool
		wantKline bool
	}{
		{DataRoleMain, true, true},
		{DataRoleInfo, false, true},
		{DataRoleCustom, false, false},
	}
	for _, test := range tests {
		event := DataEvent{Role: test.role}
		if event.IsMain() != test.wantMain || event.IsKline() != test.wantKline {
			t.Fatalf("role %v: IsMain=%v IsKline=%v", test.role, event.IsMain(), event.IsKline())
		}
	}
}

// OnBar is sugar for the main K-line: with both handlers set, main goes to OnBar and everything else to OnData.
func TestOnBarAndOnDataShareOneStrategy(t *testing.T) {
	var got []string
	job := &StratJob{Ins: &orm.Instrument{ID: 1, Symbol: "BTC/USDT"}, Strat: &TradeStrat{Handlers: Handlers{
		OnBar:  func(*StratJob) { got = append(got, "bar") },
		OnData: func(_ *StratJob, ev *DataEvent) { got = append(got, fmt.Sprint("data:", ev.Role)) },
	}}}
	job.Eng().DeliverMain(nil)
	job.Eng().DeliverData(DataRoleInfo, nil, job.Ins, nil)
	job.Eng().DeliverData(DataRoleCustom, nil, job.Ins, nil)
	job.OnWsDepth(&banexg.OrderBook{})
	job.OnWsTrades("BTC/USDT", []*banexg.Trade{{}})
	job.OnWsSeries(job.Ins, &orm.DataSeries{}, nil)
	want := fmt.Sprint([]string{"bar", "data:2", "data:3", "data:6", "data:5", "data:7"})
	if fmt.Sprint(got) != want {
		t.Fatalf("delivery order %v, want %v", got, want)
	}
	only := &StratJob{Strat: &TradeStrat{Handlers: Handlers{OnData: func(_ *StratJob, ev *DataEvent) { got = append(got, "only:"+fmt.Sprint(ev.Role)) }}}}
	got = nil
	only.Eng().DeliverMain(nil)
	if fmt.Sprint(got) != "[only:1]" {
		t.Fatalf("OnData alone must receive the main event: %v", got)
	}
}

func TestDataEventReusedPerJob(t *testing.T) {
	job := &StratJob{Ins: &orm.Instrument{ID: 1}, Strat: &TradeStrat{Handlers: Handlers{OnData: func(*StratJob, *DataEvent) {}}}}
	a := job.event(DataRoleMain, nil, job.Ins, nil)
	a.Trades = []*banexg.Trade{{}}
	b := job.event(DataRoleInfo, nil, job.Ins, nil)
	if a != b || b.Trades != nil || b.Role != DataRoleInfo {
		t.Fatal("the job event must be one reused value, reset per delivery")
	}
}
