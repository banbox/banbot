package config

import (
	"os"
	"path/filepath"
	"strings"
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

// A run's own file holds only what it computed, so moving the shared file away starts the other jobs afresh, and a
// deleted score does not come back from it.
func TestScopedPerfsFallbackAndDelete(t *testing.T) {
	dir := t.TempDir()
	legacy := filepath.Join(dir, core.PerfFileName)
	if err := os.WriteFile(legacy, []byte(legacyPerfs), 0o600); err != nil {
		t.Fatal(err)
	}
	scope := core.PerfScope{Bot: "bot", Env: "prod", Account: "a"}
	const job1, job2, job3 = "trend_follow_1_5m", "trend_follow_2_5m", "trend_follow_3_5m"
	state, _ := loadScores(dir, scope)
	setScore(state, job3, 0.5)
	state.SetJobPerf(job1, nil)
	state.DumpScopedPerfs(dir, scope)
	for range 2 { // the deletion survives further writes
		var got map[string]float64
		state, got = loadScores(dir, scope)
		if _, ok := got[job1]; ok || got[job2] != 2 || got[job3] != 0.5 {
			t.Fatalf("reload: %v", got)
		}
		state.DumpScopedPerfs(dir, scope)
	}
	if err := os.Remove(legacy); err != nil {
		t.Fatal(err)
	}
	if _, got := loadScores(dir, scope); len(got) != 1 || got[job3] != 0.5 {
		t.Fatalf("without the shared file: %v", got)
	}
}

func TestScopedPerfsLongNames(t *testing.T) {
	dir := t.TempDir()
	long := strings.Repeat("量化趋势机器人", 12)
	scopes := []core.PerfScope{{Bot: long, Env: "prod", Account: "主账户"}, {Bot: long, Env: "prod", Account: "副账户"},
		{Bot: strings.Repeat("x", 250), Env: "prod", Account: "a"}}
	seen := map[string]bool{}
	for i, scope := range scopes {
		path := scope.Path(dir)
		if name := filepath.Base(path); len(name) > 210 || seen[name] {
			t.Fatalf("name %d %q", len(name), name)
		}
		seen[filepath.Base(path)] = true
		state := core.NewStateWith()
		state.SetPerfSta("s", &core.PerfSta{OdNum: 1})
		setScore(state, "s_1_5m", float64(i+1))
		state.DumpScopedPerfs(dir, scope)
		if _, got := loadScores(dir, scope); got["s_1_5m"] != float64(i+1) {
			t.Fatalf("%d read back %v", i, got)
		}
	}
}

func TestDumpPerfsKeepsModeAndLink(t *testing.T) {
	dir := t.TempDir()
	target, link := filepath.Join(dir, "real.yml"), filepath.Join(dir, core.PerfFileName)
	if err := os.WriteFile(target, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(target, link); err != nil {
		t.Fatal(err)
	}
	state := core.NewStateWith()
	state.SetPerfSta("s", &core.PerfSta{OdNum: 3})
	state.DumpPerfs(dir)
	if info, err := os.Lstat(link); err != nil || info.Mode()&os.ModeSymlink == 0 {
		t.Fatalf("link replaced: %v %v", info, err)
	}
	info, err := os.Stat(target)
	if err != nil || info.Mode().Perm() != 0o600 || info.Size() == 0 {
		t.Fatalf("target: %v %v", info, err)
	}
	// a dangling link is left alone
	if err := os.Remove(target); err != nil {
		t.Fatal(err)
	}
	state.DumpPerfs(dir)
	if _, err := os.Stat(target); !os.IsNotExist(err) {
		t.Fatalf("dangling link written: %v", err)
	}
}
