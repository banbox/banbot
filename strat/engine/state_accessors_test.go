package engine

import (
	"sync"
	"testing"

	"github.com/banbox/banbot/strat"

	ta "github.com/banbox/banta"
)

var btc1m = strat.EnvKey{Sid: 1, TF: "1m"}
var envKey = strat.EnvKey{Sid: 2, TF: "1h"}

func TestStateLookupJobUsesStateRegistry(t *testing.T) {
	state := NewState()
	job := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "strategy",
		},
	}, Env: &ta.BarEnv{}}
	state.SetJobMap("account", btc1m, map[string]*strat.StratJob{"strategy": job})
	if got := state.LookupJob("account", btc1m, "strategy"); got != job {
		t.Fatalf("LookupJob() = %p, want %p", got, job)
	}
	if got := state.LookupJob("account", strat.EnvKey{Sid: 99, TF: "1m"}, "strategy"); got != nil {
		t.Fatalf("LookupJob(missing) = %p, want nil", got)
	}
}

func TestStateJobSnapshotsDoNotExposeMutableRegistries(t *testing.T) {
	state := NewState()
	job := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "strategy",
		},
	}, Env: &ta.BarEnv{}}
	state.SetJobMap("account", btc1m, map[string]*strat.StratJob{"strategy": job})
	state.SetInfoJobMap("account", "custom", job)

	jobs := state.JobMap("account", btc1m)
	info := state.InfoJobMap("account")
	delete(jobs, "strategy")
	delete(info["custom"], Of(job).JobKey())
	if state.LookupJob("account", btc1m, "strategy") != job {
		t.Fatal("JobMap returned the state-owned registry")
	}
	if got := state.InfoJobMap("account")["custom"][Of(job).JobKey()]; got != job {
		t.Fatal("InfoJobMap returned a state-owned registry")
	}
}

func TestStateJobSnapshotCanRaceWithRotation(t *testing.T) {
	state := NewState()
	state.SetJobMap("account", btc1m, map[string]*strat.StratJob{"strategy": {}})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				_ = state.JobMap("account", btc1m)
			}
		}()
	}
	for range 100 {
		lockJobsWriteForState(state)
		if state.accJobs["account"] == nil {
			state.accJobs["account"] = make(map[strat.EnvKey]map[string]*strat.StratJob)
		}
		if state.accJobs["account"][btc1m] == nil {
			state.accJobs["account"][btc1m] = make(map[string]*strat.StratJob)
		}
		state.accJobs["account"][btc1m]["strategy"] = &strat.StratJob{}
		unlockJobsWriteForState(state)
	}
	wg.Wait()
}

func TestVersionsSnapshotDoesNotRaceReload(t *testing.T) {
	state := NewState()
	const rounds = 200
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for i := range rounds {
			lockJobsWriteForState(state)
			state.versions = map[string]int{"strategy": i}
			unlockJobsWriteForState(state)
		}
	}()
	for range rounds {
		versions := state.VersionsSnapshot()
		versions["caller"] = 1
		if _, ok := state.Version("caller"); ok {
			t.Fatal("VersionsSnapshot exposed the state-owned registry")
		}
	}
	wg.Wait()
}

func TestStateRegistrySettersOwnMembershipAndInvalidateViews(t *testing.T) {
	state := NewState()
	state.EnsureAccount("account")
	before := state.JobMapsView("account")
	infoBefore := state.InfoJobMapView("account")
	job := &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "strategy",
		},
	}}
	members := map[string]*strat.StratJob{"strategy": job}
	infoMembers := []*strat.StratJob{job}
	state.SetJobMap("account", envKey, members)
	state.SetInfoJobMap("account", "subscription", infoMembers...)
	delete(members, "strategy")
	infoMembers[0] = nil
	if state.JobMapView("account", envKey)["strategy"] != job || state.InfoJobMapView("account")["subscription"][Of(job).JobKey()] != job {
		t.Fatal("registry retained caller-owned membership")
	}
	if len(before) != 0 || len(infoBefore) != 0 {
		t.Fatal("registry write mutated an already published view")
	}
}

func TestPublishedRegistryReadsDoNotAllocate(t *testing.T) {
	state := NewState()
	state.SetJobMap("account", envKey, map[string]*strat.StratJob{"job": {}})
	state.SetInfoJobMap("account", "subscription", &strat.StratJob{Strat: &strat.TradeStrat{
		Spec: strat.Spec{
			Name: "job",
		},
	}})
	_ = state.JobMapView("account", envKey)
	_ = state.InfoJobMapView("account")
	allocations := testing.AllocsPerRun(1000, func() {
		if len(state.JobMapView("account", envKey)) != 1 || len(state.InfoJobMapView("account")) != 1 {
			panic("missing published registry")
		}
	})
	if allocations != 0 {
		t.Fatalf("published registry reads allocated %v times", allocations)
	}
}
