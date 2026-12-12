package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/opt"
)

func TestResolveOptimizeEnvKeepsExplicitFlag(t *testing.T) {
	t.Setenv(opt.WorkbenchEnv, `{"dir":"from-env"}`)
	args := &config.CmdArgs{}
	resolveOptimizeEnv(args)
	if args.WorkbenchSpec != `{"dir":"from-env"}` {
		t.Fatalf("env spec not adopted: %q", args.WorkbenchSpec)
	}
	args = &config.CmdArgs{WorkbenchSpec: "@spec.json"}
	resolveOptimizeEnv(args)
	if args.WorkbenchSpec != "@spec.json" {
		t.Fatalf("flag overridden by env: %q", args.WorkbenchSpec)
	}
}

func TestOrderLifecycleEnabledByFlagOrEnv(t *testing.T) {
	t.Setenv(envOrderLifecycle, "")
	if orderLifecycleEnabled(&config.CmdArgs{}) {
		t.Fatal("lifecycle enabled by default")
	}
	if !orderLifecycleEnabled(&config.CmdArgs{OrderLifecycle: true}) {
		t.Fatal("--order-lifecycle ignored")
	}
	t.Setenv(envOrderLifecycle, "1")
	if !orderLifecycleEnabled(&config.CmdArgs{}) {
		t.Fatal("environment switch ignored")
	}
}

func TestOptimizeInternalFlagsAreHidden(t *testing.T) {
	root := NewRootCommand()
	command, _, err := root.Find([]string{"optimize"})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"data-prepared", "workbench-spec"} {
		flag := command.Flags().Lookup(name)
		if flag == nil || !flag.Hidden {
			t.Fatalf("flag %s must exist and be hidden: %+v", name, flag)
		}
	}
	if command.Flags().Lookup("sampler-seed") == nil {
		t.Fatal("--sampler-seed missing")
	}
}
