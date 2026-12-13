package opt

import (
	"os"
	"path/filepath"
	"reflect"
	"testing"

	"github.com/banbox/banbot/opt"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

// The web scheduler builds the worker argv; the `optimize` command parses it back into the same workbench
// settings. Nothing travels through the environment.
func TestWorkbenchSpecRoundTrip(t *testing.T) {
	lo, hi := 1.0, 9.0
	launch := sched.OptimizeLaunch{
		Args: []string{"optimize", "--opt-rounds", "7", "--sampler", "tpe"},
		Settings: opt.WorkbenchOptions{
			Parameters: map[string]opt.TrialParameter{"fast": {Min: &lo, Max: &hi}, "slow": {Values: []float64{3, 5}}},
		},
	}
	dir := filepath.Join(t.TempDir(), "task with spaces")
	argv, err := sched.OptimizeArgv(dir, launch)
	if err != nil {
		t.Fatal(err)
	}
	cmd := NewOptimize()
	if err := cmd.ParseFlags(argv[1:]); err != nil {
		t.Fatalf("child cannot parse parent argv %q: %v", argv, err)
	}
	spec, err := cmd.Flags().GetString("workbench-spec")
	if err != nil || spec != "@"+filepath.Join(dir, sched.WorkbenchSpecFile) {
		t.Fatalf("spec flag = %q, %v", spec, err)
	}
	if rounds, _ := cmd.Flags().GetInt("opt-rounds"); rounds != 7 {
		t.Fatalf("stored flags lost: rounds=%d", rounds)
	}
	got, parseErr := opt.ParseWorkbenchSpec(spec)
	if parseErr != nil {
		t.Fatal(parseErr)
	}
	want := launch.Settings
	want.Dir = filepath.Join(dir, sched.ResultsDir)
	if !reflect.DeepEqual(*got, want) {
		t.Fatalf("round trip changed settings: got %+v want %+v", *got, want)
	}
	if _, err := os.Stat(filepath.Join(dir, sched.WorkbenchSpecFile)); err != nil {
		t.Fatal(err)
	}
}

// The environment variable no longer reaches the worker: only the flag fills the options.
func TestWorkbenchSpecIgnoresEnvironment(t *testing.T) {
	t.Setenv("BANBOT_OPT_WORKBENCH", `{"dir":"from-env"}`)
	cmd := NewOptimize()
	if err := cmd.ParseFlags(nil); err != nil {
		t.Fatal(err)
	}
	if spec, _ := cmd.Flags().GetString("workbench-spec"); spec != "" {
		t.Fatalf("spec taken from the environment: %q", spec)
	}
}
