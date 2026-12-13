package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/goods"
	"github.com/banbox/banbot/rtenv"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banbot/script/stratjs"
	"github.com/banbox/banbot/strat/engine"
)

// Two Roots in one process share nothing: the kill switch, the process registry and the script wiring of one
// never reach the other. This is what the explicit process owner buys over package-level state.

func TestRootsHaveIndependentKillSwitches(t *testing.T) {
	a, b := NewRoot(), NewRoot()
	pa, pb := a.NewProcess(), b.NewProcess()
	t.Cleanup(func() { pa.Close(); pb.Close() })
	if pa.KillSwitch() != a.KillSwitch() || pb.KillSwitch() != b.KillSwitch() || a.KillSwitch() == b.KillSwitch() {
		t.Fatal("a Process must carry the kill switch of its Root, and Roots must not share one")
	}
	rta, err := pa.NewRuntime(runtimepkg.Options{})
	if err != nil {
		t.Fatal(err)
	}
	rta2, err := pa.NewRuntime(runtimepkg.Options{})
	if err != nil {
		t.Fatal(err)
	}
	rtb, err := pb.NewRuntime(runtimepkg.Options{})
	if err != nil {
		t.Fatal(err)
	}
	if rta.Kill != a.KillSwitch() || rta2.Kill != a.KillSwitch() || rtb.Kill != b.KillSwitch() {
		t.Fatal("every runtime of a Root carries the Root's kill switch in its Env")
	}
	a.KillSwitch().Trip("drawdown", "agent")
	if !rta.Kill.Tripped() || !rta2.Kill.Tripped() {
		t.Fatal("a trip must reach every runtime of the same Root")
	}
	if rtb.Kill.Tripped() || b.KillSwitch().Tripped() {
		t.Fatal("a trip leaked into another Root")
	}
	b.KillSwitch().Trip("other", "agent")
	a.KillSwitch().Reset("admin")
	if rta.Kill.Tripped() || !rtb.Kill.Tripped() {
		t.Fatal("a reset must stay inside its Root")
	}
}

func TestRootsStopOnlyTheirOwnProcesses(t *testing.T) {
	a, b := NewRoot(), NewRoot()
	pa, pb := a.NewProcess(), b.NewProcess()
	t.Cleanup(func() { pa.Close(); pb.Close() })
	rta, err := pa.NewRuntime(runtimepkg.Options{})
	if err != nil {
		t.Fatal(err)
	}
	rtb, err := pb.NewRuntime(runtimepkg.Options{})
	if err != nil {
		t.Fatal(err)
	}
	a.StopAndWaitProcesses()
	if rta.Core.Context().Err() == nil {
		t.Fatal("the Root's own runtime was not stopped")
	}
	if rtb.Core.Context().Err() != nil {
		t.Fatal("stopping one Root stopped another Root's runtime")
	}
	b.StopAndWaitProcesses()
	if rtb.Core.Context().Err() == nil {
		t.Fatal("the second Root's runtime was not stopped")
	}
}

func TestRootsHaveIndependentScriptHosts(t *testing.T) {
	dir := t.TempDir() // the same script directory on both Roots
	a, b := NewRoot(), NewRoot()
	sha, err := a.installScriptHost(dir)
	if err != nil || sha == nil {
		t.Fatalf("installScriptHost a: %v %v", sha, err)
	}
	shb, err := b.installScriptHost(dir)
	if err != nil || shb == nil {
		t.Fatalf("installScriptHost b: %v %v", shb, err)
	}
	if sha == shb || sha.reg == shb.reg || sha.store == shb.store || sha.host == shb.host {
		t.Fatal("Roots must not share a script registry, store or strategy host")
	}
	if again, _ := a.installScriptHost(dir); again != sha {
		t.Fatal("a Root must keep one script host per data directory")
	}
	resolves := func(sh *scriptShared) bool {
		state := engine.NewState()
		stratjs.Attach(state, sh.host)
		_, bad := state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:wire_t"})
		return bad == nil
	}
	n, _, err := sha.store.Put("wire_t", wiringStrategy, "test", "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = sha.reg.Activate("wire_t", n); err != nil {
		t.Fatal(err)
	}
	if !resolves(sha) {
		t.Fatal("an activation must reach the Root's own strategy host")
	}
	if resolves(shb) {
		t.Fatal("an activation leaked into another Root's registry")
	}
}

func TestRootsHaveIndependentScriptFilterHosts(t *testing.T) {
	dir := t.TempDir()
	a, b := NewRoot(), NewRoot()
	sha, _ := a.installScriptHost(dir)
	shb, _ := b.installScriptHost(dir)
	pa, pb := a.NewProcess(), b.NewProcess()
	t.Cleanup(func() { pa.Close(); pb.Close() })
	sha.attach(pa)
	shb.attach(pb)
	rta, err := pa.NewRuntime(runtimepkg.Options{})
	if err != nil {
		t.Fatal(err)
	}
	rtb, err := pb.NewRuntime(runtimepkg.Options{})
	if err != nil {
		t.Fatal(err)
	}
	// the filter hosts resolve scripts through the registry of their own Root only
	n, _, err := sha.store.Put("rank", "const meta = {name:'rank', slot:'filter'};\nfunction filter(ctx){ return ctx.symbols; }", "test", "test")
	if err != nil {
		t.Fatal(err)
	}
	if _, err = sha.reg.Activate("rank", n); err != nil {
		t.Fatal(err)
	}
	filter := func(rt *runtimepkg.Runtime) bool {
		f, err := goods.CreateFilter(&config.CommonPairFilter{Name: goods.ScriptFilterName, Items: map[string]any{"script": "rank", "on_error": "empty"}}, true)
		if err != nil {
			t.Fatal(err)
		}
		sf := f.(*goods.ScriptFilter)
		_, _ = sf.Apply(&goods.FilterContext{Env: &rtenv.Env{Symbols: rt.Symbols}}, []string{"AAA/USDT"}, 1)
		return sf.LastError() == ""
	}
	if !filter(rta) {
		t.Fatal("the Root's filter host must see its own active script")
	}
	if filter(rtb) {
		t.Fatal("a filter host resolved a script of another Root")
	}
}
