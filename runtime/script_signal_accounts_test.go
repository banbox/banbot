package runtime

import (
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	ctl "github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/script"
	scriptsignal "github.com/banbox/banbot/script/signal"
)

// accountSigs are the runners of a two account process: one per account, one script store, registry and directory.
type accountSigs struct {
	*sigEnv
	sigs map[string]*ScriptSignal
	svcs map[string]*ctl.RemoteCommandService
}

func newAccountSigs(t *testing.T) *accountSigs {
	e := &sigEnv{t: t, dir: t.TempDir()}
	e.store = script.NewFileStore(e.dir + "/store")
	e.clock.Store(1_700_000_000_000 - 1_700_000_000_000%sigHour + 10_000)
	m := &accountSigs{sigEnv: e}
	m.startBoth()
	t.Cleanup(m.stopBoth)
	return m
}

func (m *accountSigs) startBoth() {
	e := m.sigEnv
	e.reg = script.NewRegistry(e.store, script.RegistryOptions{MaxFailures: 2})
	m.sigs, m.svcs = map[string]*ScriptSignal{}, map[string]*ctl.RemoteCommandService{}
	acts, err := scriptsignal.OpenActivationStore(e.dir + "/sig/activations.json")
	if err != nil {
		e.t.Fatal(err)
	}
	for _, account := range []string{"alpha", "beta"} {
		deps := &biz.RuntimeDeps{
			Env:      &rtenv.Env{Core: core.NewStateWith(core.WithEnv(core.EnvDryRun))},
			Trading:  biz.NewTradingState(),
			Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{account: {}}), DefaultAccount: account,
		}
		sig, err := newScriptSignal(deps, ScriptSignalOptions{
			Registry: e.reg, Store: e.store, Dir: e.dir + "/sig", Activations: acts,
			Send: func(msg map[string]interface{}) { e.mu.Lock(); e.msgs = append(e.msgs, msg); e.mu.Unlock() },
			Runner: scriptsignal.Options{TickInterval: 5 * time.Millisecond, NotifyInterval: time.Millisecond,
				DataRetry: time.Millisecond, DataWait: 20 * time.Millisecond},
		}, scriptSignalParts{clock: e.clock.Load, reader: sigRows{}, newData: func() script.DataReader { return nil }})
		if err != nil {
			e.t.Fatal(err)
		}
		m.sigs[account], m.svcs[account] = sig, ctl.NewRemoteCommandService(deps)
	}
}

func (m *accountSigs) stopBoth() {
	for _, s := range m.sigs {
		s.Stop()
	}
}

func (m *accountSigs) activate(account, name string) error {
	_, err := m.svcs[account].Run(ctl.RemoteCommand{Source: ctl.RemoteSourceWeb, Actor: "u", Account: account,
		Action: ctl.RemoteActionScriptActivate,
		Script: &ctl.RemoteScript{ID: name, Pairs: []string{"BTC/USDT"}, TimeFrames: []string{"1h"}}})
	if err != nil {
		return err
	}
	return nil
}

func (m *accountSigs) putNamed(name string) {
	src := "const meta={name:'" + name + "',slot:'signal',capabilities:['notify']};\n" +
		"function onBar(ctx){ ctx.notify('info','" + name + " '+ctx.account); }"
	if _, _, err := m.store.Put(name, src, "", "test"); err != nil {
		m.t.Fatal(err)
	}
}

func (m *accountSigs) running() map[string][]string {
	out := map[string][]string{}
	for account, s := range m.sigs {
		for _, st := range s.runner.Status() {
			out[account] = append(out[account], st.ID)
		}
	}
	return out
}

func TestScriptSignalRunsOncePerActivationInMultiAccountProcess(t *testing.T) {
	m := newAccountSigs(t)
	m.putNamed("one")
	m.putNamed("two")
	if err := m.activate("alpha", "one"); err != nil {
		t.Fatal(err)
	}
	if err := m.activate("beta", "two"); err != nil {
		t.Fatal(err)
	}
	// a second account cannot take over (and so cannot double-run) an enabled script
	if err := m.activate("beta", "one"); err == nil {
		t.Fatal("beta enabled a script that already runs for alpha")
	}
	check := func(stage string) {
		t.Helper()
		got := m.running()
		if len(got["alpha"]) != 1 || got["alpha"][0] != "one" || len(got["beta"]) != 1 || got["beta"][0] != "two" {
			t.Fatalf("%s: each activation must run once, for its account: %v", stage, got)
		}
	}
	check("live")
	m.stopBoth()
	m.startBoth()
	check("after restart")

	// disabling through the registry stops the script and forgets the activation
	if err := m.reg.Disable("one"); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(3 * time.Second)
	for len(m.running()["alpha"]) != 0 && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if got := m.running(); len(got["alpha"]) != 0 || len(got["beta"]) != 1 {
		t.Fatalf("after disable: %v", got)
	}
	if acts := m.sigs["beta"].acts.All(); len(acts) != 1 || acts["two"].Account != "beta" {
		t.Fatalf("persisted activations: %+v", acts)
	}
}
