package entry

import (
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/script/stratjs"
)

const wiringStrategy = `const meta = {name:"wire_t", version:1, slot:"strategy", timeframes:["1h"], warmup:10, capabilities:["data.read"]};
function onBar(ctx) {}`

// installScriptHost must make a script activated in the shared registry
// resolvable as a js: strategy, and be idempotent per data dir.
func TestInstallScriptHostResolvesActivatedStrategy(t *testing.T) {
	dir := t.TempDir()
	root := NewRoot()
	sh, err := root.installScriptHost(dir)
	if err != nil || sh == nil {
		t.Fatalf("installScriptHost: %v %v", sh, err)
	}
	again, err := root.installScriptHost(dir)
	if err != nil || again != sh {
		t.Fatalf("installScriptHost must be idempotent per dir: %v %v", again, err)
	}
	state := engine.NewState()
	stratjs.Attach(state, sh.host)
	resolves := func() bool {
		_, bad := state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:wire_t"})
		return bad == nil
	}
	if resolves() {
		t.Fatal("inactive script must not resolve")
	}
	n, _, err := sh.store.Put("wire_t", wiringStrategy, "test", "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = sh.reg.Activate("wire_t", n); err != nil {
		t.Fatal(err)
	}
	if !resolves() {
		t.Fatal("activated script must resolve as js: strategy")
	}
	if p := sh.reg.Get("wire_t"); p == nil || p.Meta.Slot != script.SlotStrategy {
		t.Fatalf("registry lost the active program: %+v", p)
	}
	if empty, err := root.installScriptHost(""); err != nil || empty != nil {
		t.Fatalf("empty data dir must be a no-op: %v %v", empty, err)
	}
}
