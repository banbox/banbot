package entry

import (
	"testing"

	"github.com/banbox/banbot/opt"
)

func TestResolveOptimizeEnvKeepsExplicitFlag(t *testing.T) {
	t.Setenv(opt.WorkbenchEnv, `{"dir":"from-env"}`)
	args := &opt.Options{}
	resolveOptimizeEnv(args)
	if args.WorkbenchSpec != `{"dir":"from-env"}` {
		t.Fatalf("env spec not adopted: %q", args.WorkbenchSpec)
	}
	args = &opt.Options{WorkbenchSpec: "@spec.json"}
	resolveOptimizeEnv(args)
	if args.WorkbenchSpec != "@spec.json" {
		t.Fatalf("flag overridden by env: %q", args.WorkbenchSpec)
	}
}

func TestOrderLifecycleEnabledByFlagOrEnv(t *testing.T) {
	t.Setenv(envOrderLifecycle, "")
	if orderLifecycleEnabled(RunOptions{}) {
		t.Fatal("lifecycle enabled by default")
	}
	if !orderLifecycleEnabled(RunOptions{OrderLifecycle: true}) {
		t.Fatal("--order-lifecycle ignored")
	}
	t.Setenv(envOrderLifecycle, "1")
	if !orderLifecycleEnabled(RunOptions{}) {
		t.Fatal("environment switch ignored")
	}
}
