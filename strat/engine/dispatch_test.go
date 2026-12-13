package engine

import (
	"sync"
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/orm"
)

func dispatchJobs(keys ...strat.EnvKey) map[strat.EnvKey]map[string]*strat.StratJob {
	byEnv := map[strat.EnvKey]map[string]*strat.StratJob{}
	for _, key := range keys {
		byEnv[key] = map[string]*strat.StratJob{"s": {TimeFrame: key.TF}}
	}
	return byEnv
}

func TestJobDispatchLookupMatchesRegistry(t *testing.T) {
	cases := map[string][]strat.EnvKey{
		"dense":  {{Sid: 10, TF: "1h"}, {Sid: 10, TF: "1d"}, {Sid: 11, TF: "1h"}, {Sid: 14, TF: "5m"}},
		"sparse": {{Sid: 1, TF: "1h"}, {Sid: 900000, TF: "1h"}, {Sid: 2, TF: "1d"}},
		"single": {{Sid: 5, TF: "1h"}},
		"empty":  nil,
	}
	for name, keys := range cases {
		t.Run(name, func(t *testing.T) {
			state := NewState()
			state.accJobs["acc"] = dispatchJobs(keys...)
			state.accJobs["other"] = dispatchJobs(strat.EnvKey{Sid: 10, TF: "1h"})
			for _, key := range keys {
				got := state.JobMapView("acc", key)
				if got == nil || got["s"] == nil || got["s"].TimeFrame != key.TF {
					t.Fatalf("lookup %v = %v", key, got)
				}
			}
			for _, miss := range []strat.EnvKey{{Sid: 10, TF: "4h"}, {Sid: 12, TF: "1h"}, {Sid: -1, TF: "1h"}, {Sid: 2000000, TF: "1h"}} {
				if got := state.JobMapView("acc", miss); len(got) > 0 {
					t.Fatalf("lookup of missing %v = %v", miss, got)
				}
			}
			if got := state.JobMapView("nobody", strat.EnvKey{Sid: 10, TF: "1h"}); got != nil {
				t.Fatalf("unknown account resolved: %v", got)
			}
			if got := state.JobMapView("other", strat.EnvKey{Sid: 10, TF: "1h"}); len(got) != 1 {
				t.Fatalf("second account lost: %v", got)
			}
		})
	}
}

func TestJobDispatchRebuildsAfterRegistryWrite(t *testing.T) {
	state := NewState()
	key := strat.EnvKey{Sid: 3, TF: "1h"}
	if got := state.JobMapView("acc", key); got != nil {
		t.Fatalf("empty registry resolved %v", got)
	}
	first := state.registrySnapshot()
	lockJobsWriteForState(state)
	state.accJobs["acc"] = dispatchJobs(key)
	unlockJobsWriteForState(state)
	if got := state.JobMapView("acc", key); got == nil || got["s"] == nil {
		t.Fatal("registry write not visible through the dispatch table")
	}
	if second := state.registrySnapshot(); second == first {
		t.Fatal("snapshot not rebuilt after a write")
	}
	if a, b := state.registrySnapshot(), state.registrySnapshot(); a != b {
		t.Fatal("clean snapshot must be reused")
	}
}

// Readers on the bar path never take the registry lock while writers rotate pairs.
func TestJobDispatchConcurrentReadWrite(t *testing.T) {
	state := NewState()
	var wg sync.WaitGroup
	stop := make(chan struct{})
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					_ = state.JobMapView("acc", strat.EnvKey{Sid: 1, TF: "1h"})
					_ = state.InfoJobMapView("acc")
				}
			}
		}()
	}
	for i := 0; i < 200; i++ {
		lockJobsWriteForState(state)
		state.accJobs["acc"] = dispatchJobs(strat.EnvKey{Sid: 1, TF: "1h"}, strat.EnvKey{Sid: int32(i + 2), TF: "1h"})
		unlockJobsWriteForState(state)
		lockInfoJobsWrite(state)
		state.accInfoJobs["acc"] = map[string]map[strat.JobKey]*strat.StratJob{}
		unlockInfoJobsWrite(state)
	}
	close(stop)
	wg.Wait()
	if got := state.JobMapView("acc", strat.EnvKey{Sid: 1, TF: "1h"}); got == nil {
		t.Fatal("final registry state lost")
	}
}

func TestSetDataBindsOnceAndKeepsHubFloor(t *testing.T) {
	ins := &orm.Instrument{ID: 1, Symbol: "AAA/USDT"}
	job := &strat.StratJob{Ins: ins, TimeFrame: "1h", Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			WarmupNum: 3000,
		},
		Handlers: strat.Handlers{
			OnEvent: func(*strat.StratJob, *strat.Event) {},
		},
	}}
	evt := &orm.DataSeries{Source: "kline", Sid: 1, Ins: ins, TimeFrame: "1h", TimeMS: 3600000, EndMS: 7200000,
		Values: map[string]any{"close": 1.0}}
	if bound, events := Of(job).Eng().Flags(); bound || events {
		t.Fatalf("flags before bind = %v %v", bound, events)
	}
	Of(job).Eng().SetData(evt)
	if bound, events := Of(job).Eng().Flags(); !bound || !events {
		t.Fatalf("flags after bind = %v %v", bound, events)
	}
	if job.DataHub == nil || job.DataHub.MaxCache() < 3100 {
		t.Fatalf("hub cache floor not raised at bind: %+v", job.DataHub)
	}
	hub := job.DataHub
	Of(job).Eng().SetData(evt)
	if job.DataHub != hub || !Of(job).Eng().WantsEvents() {
		t.Fatal("steady-state SetData rebound the job")
	}
	plain := &strat.StratJob{Ins: ins, TimeFrame: "1h", Strat: &strat.TradeStrat{}}
	Of(plain).Eng().SetData(evt)
	if bound, _ := Of(plain).Eng().Flags(); Of(plain).Eng().WantsEvents() || !bound {
		t.Fatalf("plain job flags bound = %v", bound)
	}
}

func TestInspectionJobSkipsFinBindingAtConstruction(t *testing.T) {
	job := strat.NewInspectionJob(&strat.TradeStrat{}, nil, &orm.Instrument{ID: 1, Symbol: "AAA/USDT"}, "1h", "", func(string) {})
	if !Of(job).Eng().FinUnbound() {
		t.Fatal("an inspection job must start with no fundamentals views")
	}
	_ = job.Orders().Open(&strat.EnterReq{})
	real := &strat.StratJob{}
	if Of(real).Eng().Inspecting() {
		t.Fatal("real jobs carry no inspection hook")
	}
}
