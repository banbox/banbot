package config

import (
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/banbox/banbot/core"
)

const legacyPerfs = `trend_follow:
    od_num: 9
    delta: 1
    perf:
        1_5m: 9|1.50000|0.70000
        2_5m: 9|2.00000|2.00000
`

var perfEnabled = &StratPerfConfig{Enable: true}

func loadScores(dir string, scope core.PerfScope) (*core.State, map[string]float64) {
	state := core.NewStateWith()
	LoadScopedPerfs(dir, scope, state, perfEnabled)
	jobs, _ := state.PerformanceSnapshot()
	res := map[string]float64{}
	for key, perf := range jobs {
		res[key] = perf.Score
	}
	return state, res
}

func setScore(state *core.State, key string, score float64) {
	state.WithPerformance(func(jobs map[string]*core.JobPerf, _ map[string]*core.PerfSta) {
		jobs[key] = &core.JobPerf{Num: 10, Score: score}
	})
}

// A score feeds stake sizing: an upgrade must not change what a bot reads until that bot writes, and nobody else's
// write may change it.
func TestScopedPerfs(t *testing.T) {
	dir := t.TempDir()
	legacy := filepath.Join(dir, core.PerfFileName)
	if err := os.WriteFile(legacy, []byte(legacyPerfs), 0o600); err != nil {
		t.Fatal(err)
	}
	real := core.PerfScope{Bot: "bot", Env: "prod", Account: "user1"}
	paper := core.PerfScope{Bot: "bot", Env: "dry_run", Account: "user1"}
	const job1, job2 = "trend_follow_1_5m", "trend_follow_2_5m"
	want := func(scope core.PerfScope, s1, s2 float64) {
		t.Helper()
		if _, got := loadScores(dir, scope); got[job1] != s1 || got[job2] != s2 {
			t.Fatalf("%+v: %v, want %v %v", scope, got, s1, s2)
		}
	}
	want(real, 0.7, 2)
	want(paper, 0.7, 2)

	state, _ := loadScores(dir, paper)
	setScore(state, job1, 0.001)
	state.DumpScopedPerfs(dir, paper)
	want(paper, 0.001, 2)
	want(real, 0.7, 2)
	want(core.PerfScope{Bot: "bot", Env: "dry_run", Account: "User1"}, 0.7, 2)
	if data, err := os.ReadFile(legacy); err != nil || string(data) != legacyPerfs {
		t.Fatalf("legacy file changed: %v\n%s", err, data)
	}

	state, _ = loadScores(dir, real)
	setScore(state, job2, 1.5)
	state.DumpScopedPerfs(dir, real)
	want(real, 0.7, 1.5)
	want(paper, 0.001, 2)
}

func TestScopedPerfsConcurrentWriters(t *testing.T) {
	dir := t.TempDir()
	scopes := []core.PerfScope{{Bot: "a", Env: "prod", Account: "x"}, {Bot: "a", Env: "prod", Account: "y"},
		{Bot: "b", Env: "prod", Account: "x"}, {Bot: "a.prod", Env: "x", Account: ""}}
	var wg sync.WaitGroup
	for i, scope := range scopes {
		wg.Add(1)
		go func() {
			defer wg.Done()
			state := core.NewStateWith()
			state.WithPerformance(func(_ map[string]*core.JobPerf, stas map[string]*core.PerfSta) {
				stas["s"] = &core.PerfSta{OdNum: 1}
			})
			for n := range 50 {
				setScore(state, "s_1_5m", float64(i*100+n))
				state.DumpScopedPerfs(dir, scope)
				if _, got := loadScores(dir, scope); got["s_1_5m"] != float64(i*100+n) {
					t.Errorf("%+v write %d read back %v", scope, n, got)
					return
				}
			}
		}()
	}
	wg.Wait()
}
