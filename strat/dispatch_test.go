package strat

import (
	"sync"
	"testing"

	"github.com/banbox/banbot/orm"
)

func dispatchJobs(keys ...EnvKey) map[EnvKey]map[string]*StratJob {
	byEnv := map[EnvKey]map[string]*StratJob{}
	for _, key := range keys {
		byEnv[key] = map[string]*StratJob{"s": {TimeFrame: key.TF}}
	}
	return byEnv
}

func TestJobDispatchLookupMatchesRegistry(t *testing.T) {
	cases := map[string][]EnvKey{
		"dense":  {{Sid: 10, TF: "1h"}, {Sid: 10, TF: "1d"}, {Sid: 11, TF: "1h"}, {Sid: 14, TF: "5m"}},
		"sparse": {{Sid: 1, TF: "1h"}, {Sid: 900000, TF: "1h"}, {Sid: 2, TF: "1d"}},
		"single": {{Sid: 5, TF: "1h"}},
		"empty":  nil,
	}
	for name, keys := range cases {
		t.Run(name, func(t *testing.T) {
			state := NewState()
			state.accJobs["acc"] = dispatchJobs(keys...)
			state.accJobs["other"] = dispatchJobs(EnvKey{Sid: 10, TF: "1h"})
			for _, key := range keys {
				got := state.JobMapView("acc", key)
				if got == nil || got["s"] == nil || got["s"].TimeFrame != key.TF {
					t.Fatalf("lookup %v = %v", key, got)
				}
			}
			for _, miss := range []EnvKey{{Sid: 10, TF: "4h"}, {Sid: 12, TF: "1h"}, {Sid: -1, TF: "1h"}, {Sid: 2000000, TF: "1h"}} {
				if got := state.JobMapView("acc", miss); len(got) > 0 {
					t.Fatalf("lookup of missing %v = %v", miss, got)
				}
			}
			if got := state.JobMapView("nobody", EnvKey{Sid: 10, TF: "1h"}); got != nil {
				t.Fatalf("unknown account resolved: %v", got)
			}
			if got := state.JobMapView("other", EnvKey{Sid: 10, TF: "1h"}); len(got) != 1 {
				t.Fatalf("second account lost: %v", got)
			}
		})
	}
}

func TestJobDispatchRebuildsAfterRegistryWrite(t *testing.T) {
	state := NewState()
	key := EnvKey{Sid: 3, TF: "1h"}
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
					_ = state.JobMapView("acc", EnvKey{Sid: 1, TF: "1h"})
					_ = state.InfoJobMapView("acc")
				}
			}
		}()
	}
	for i := 0; i < 200; i++ {
		lockJobsWriteForState(state)
		state.accJobs["acc"] = dispatchJobs(EnvKey{Sid: 1, TF: "1h"}, EnvKey{Sid: int32(i + 2), TF: "1h"})
		unlockJobsWriteForState(state)
		lockInfoJobsWrite(state)
		state.accInfoJobs["acc"] = map[string]map[JobKey]*StratJob{}
		unlockInfoJobsWrite(state)
	}
	close(stop)
	wg.Wait()
	if got := state.JobMapView("acc", EnvKey{Sid: 1, TF: "1h"}); got == nil {
		t.Fatal("final registry state lost")
	}
}

func TestSetDataBindsOnceAndKeepsHubFloor(t *testing.T) {
	ins := &orm.Instrument{ID: 1, Symbol: "AAA/USDT"}
	job := &StratJob{Ins: ins, TimeFrame: "1h", Strat: &TradeStrat{WarmupNum: 3000, OnEvent: func(*StratJob, *Event) {}}}
	evt := &orm.DataSeries{Source: "kline", Sid: 1, Ins: ins, TimeFrame: "1h", TimeMS: 3600000, EndMS: 7200000,
		Values: map[string]any{"close": 1.0}}
	if f := job.flags.Load(); f != 0 {
		t.Fatalf("flags before bind = %b", f)
	}
	job.SetData(evt)
	if f := job.flags.Load(); f&jobFlagBound == 0 || f&jobFlagEvents == 0 {
		t.Fatalf("flags after bind = %b", f)
	}
	if job.DataHub == nil || job.DataHub.limit < 3100 {
		t.Fatalf("hub cache floor not raised at bind: %+v", job.DataHub)
	}
	hub := job.DataHub
	job.SetData(evt)
	if job.DataHub != hub || !job.wantsEvents() {
		t.Fatal("steady-state SetData rebound the job")
	}
	plain := &StratJob{Ins: ins, TimeFrame: "1h", Strat: &TradeStrat{}}
	plain.SetData(evt)
	if plain.wantsEvents() || plain.flags.Load()&jobFlagBound == 0 {
		t.Fatalf("plain job flags = %b", plain.flags.Load())
	}
}

func TestInspectionJobSkipsFinBindingAtConstruction(t *testing.T) {
	job := NewInspectionJob(&TradeStrat{}, nil, &orm.Instrument{ID: 1, Symbol: "AAA/USDT"}, "1h", "", func(string) {})
	if job.fin != finNone {
		t.Fatal("an inspection job must start with no fundamentals views")
	}
	_ = job.OpenOrder(&EnterReq{})
	real := &StratJob{}
	if real.inspect != nil {
		t.Fatal("real jobs carry no inspection hook")
	}
}

// Two states resolve "js:" strategies through their own script hosts.
func TestScriptHostIsPerState(t *testing.T) {
	srcA := &fakeScriptSource{}
	srcB := &fakeScriptSource{}
	a, b := NewState(), NewState()
	a.SetScriptSource(srcA)
	b.SetScriptSource(srcB)
	if a.scriptSource() != srcA || b.scriptSource() != srcB {
		t.Fatal("script source leaked across states")
	}
	shared := NewScriptHost()
	a.SetScriptHost(shared)
	b.SetScriptHost(shared)
	shared.SetSource(srcA)
	if a.scriptSource() != srcA || b.scriptSource() != srcA {
		t.Fatal("a shared host must be seen by every state it is attached to")
	}
	var nilState *State
	if nilState.scriptSource() != nil {
		t.Fatal("nil state has no script source")
	}
	if _, ok := GetStrategyFactory(ScriptStratPrefix + "x"); ok {
		t.Fatal("the process-wide table must not resolve js: names")
	}
}
