package entry

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

// After a Web build replaces the executable the server must not serve strategy code from its own image.
func TestRebuiltExecutableRunsInNewProcess(t *testing.T) {
	dir := t.TempDir()
	exe := filepath.Join(dir, "bot")
	if err := os.WriteFile(exe, []byte("v1"), 0o700); err != nil {
		t.Fatal(err)
	}
	started := readBuildStamp(exe)
	list := func(context.Context) ([]string, error) { return []string{"new:Strat"}, nil }
	if started.rebuilt() || started.strategyKnown(list) != nil {
		t.Fatal("an unchanged executable counts as rebuilt")
	}
	if err := os.WriteFile(exe, []byte("v2 longer"), 0o700); err != nil {
		t.Fatal(err)
	}
	known := started.strategyKnown(list)
	if known == nil || !known("new:Strat") || known("other:Strat") {
		t.Fatal("the new build's strategy names are not used")
	}
	spec, loadErr := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: dir,
		ConfigData: "time_start: '20250101'\ntime_end: '20250701'\nrun_policy: [{name: new:Strat, run_timeframes: [1h]}]\n"}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if err := validateBacktestRunSpec(spec, known); err != nil {
		t.Fatal(err)
	}
	if _, err := InspectBacktestRunSpecWith(spec, InspectOptions{KnownStrategy: known}); err != nil {
		t.Fatal(err)
	}
	if err := ValidateBacktestRunSpec(spec); err == nil || !strings.Contains(err.Error(), "strategy not found") {
		t.Fatalf("registry-only preflight = %v", err)
	}

	executor := NewInProcessBacktests(dir, dir, nil, parseTestBacktest)
	defer executor.Close()
	executor.build = started
	err := executor.Run(t.Context(), &ormu.Task{Args: "--no-default --out " + filepath.Join(dir, "o")}, nil)
	if !errors.Is(err, sched.ErrNotInProcess) {
		t.Fatalf("run after rebuild = %v, want ErrNotInProcess", err)
	}
}
