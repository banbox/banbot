package entry

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/internal/registry"
)

// fakeEngine is a registered-only engine (the shape of a new engine such as statarb).
type fakeEngine struct {
	name     string
	accounts []string
	ran      *[]string
	guests   *int
	host     bool
}

func (f fakeEngine) Name() string { return f.name }
func (f fakeEngine) Plan(_ *config.Spec, cmd Command) (EnginePlan, error) {
	return EnginePlan{Engine: f.name, Accounts: slices.Clone(f.accounts), LogName: f.name}, nil
}
func (f fakeEngine) Backtest(_ context.Context, env *BacktestEnv) error {
	*f.ran = append(*f.ran, f.name)
	if f.guests != nil {
		*f.guests = len(env.guests)
	}
	return nil
}
func (f fakeEngine) Live(_ context.Context, _ *LiveEnv, account string) error {
	*f.ran = append(*f.ran, f.name+":"+account)
	return nil
}

type fakeHost struct{ fakeEngine }

func (fakeHost) replayHost() {}

type fakeGuest struct{ fakeEngine }

func (fakeGuest) joinReplay(*sharedReplay) error { return nil }

func TestBuiltInEnginesAreRegistered(t *testing.T) {
	for _, name := range []string{config.EngineFactor, config.EngineTimeSeries} {
		engine, ok := LookupEngine(name)
		if !ok || engine.Name() != name {
			t.Fatalf("engine %s is not registered: %v", name, ok)
		}
	}
	if _, ok := engineRegistry.Get(config.EngineFactor).(ReplayHost); !ok {
		t.Fatal("the factor engine owns the replay clock")
	}
	if _, ok := engineRegistry.Get(config.EngineTimeSeries).(ReplayGuest); !ok {
		t.Fatal("the time-series engine replays as a guest of the host")
	}
	if _, ok := engineRegistry.Get(config.EngineFactor).(LiveEngine); !ok {
		t.Fatal("factor is a live engine")
	}
}

func TestRegisterEngineValidation(t *testing.T) {
	var ran []string
	if err := RegisterEngine("", fakeEngine{ran: &ran}); err == nil {
		t.Fatal("empty name accepted")
	}
	if err := RegisterEngine("a", fakeEngine{name: "b", ran: &ran}); err == nil {
		t.Fatal("engine registered under a foreign name")
	}
	if err := RegisterEngine(config.EngineFactor, factorEngine{}); err == nil {
		t.Fatal("duplicate registration accepted")
	}
}

func TestEngineForSelectsRegisteredOrComposite(t *testing.T) {
	var ran []string
	reg := registry.New[string, Engine]("test engines")
	reg.MustRegister("statarb", fakeEngine{name: "statarb", ran: &ran})
	reg.MustRegister("host", fakeHost{fakeEngine{name: "host", ran: &ran}})
	single, err := engineIn(reg, []string{"statarb"})
	if err != nil || single.Name() != "statarb" {
		t.Fatalf("single engine: %v %v", single, err)
	}
	mixed, err := engineIn(reg, []string{"statarb", "host"})
	if err != nil {
		t.Fatal(err)
	}
	composite, ok := mixed.(*Composite)
	if !ok || composite.Name() != "host+statarb" {
		t.Fatalf("host engine must lead the composite: %#v", mixed)
	}
	if _, err := engineIn(reg, []string{"missing"}); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("unknown engine accepted: %v", err)
	}
	if _, err := engineIn(reg, nil); err == nil {
		t.Fatal("no engine accepted")
	}
}

func TestCompositeAccountsBelongToFirstPart(t *testing.T) {
	var ran []string
	host := fakeHost{fakeEngine{name: "host", accounts: []string{"a", "b"}, ran: &ran}}
	guest := fakeEngine{name: "guest", accounts: []string{"b", "c"}, ran: &ran}
	composite := NewComposite(guest, host)
	plan, err := composite.Plan(nil, CommandTrade)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(plan.Accounts, []string{"a", "b", "c"}) || plan.LogName != "host" {
		t.Fatalf("plan = %+v", plan)
	}
	if part, _ := plan.Part("guest"); !slices.Equal(part.Accounts, []string{"c"}) {
		t.Fatalf("a shared account must stay with the host: %+v", part)
	}
	env := &LiveEnv{Plan: plan}
	owner, err := composite.owner(env, "b")
	if err == nil && owner != nil {
		t.Fatal("fake engines are not live engines")
	}
	if _, err := composite.owner(env, "zz"); err == nil {
		t.Fatal("unplanned account has an owner")
	}
}

func TestCompositeBacktestAttachesGuestsToHost(t *testing.T) {
	var ran []string
	guests := 0
	host := fakeHost{fakeEngine{name: "host", ran: &ran, guests: &guests}}
	guest := fakeGuest{fakeEngine{name: "guest", ran: &ran}}
	composite := NewComposite(guest, host)
	if err := composite.Backtest(context.Background(), &BacktestEnv{}); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(ran, []string{"host"}) || guests != 1 {
		t.Fatalf("the host must replay with its guests: ran=%v guests=%d", ran, guests)
	}
	// an engine that cannot join a replay refuses the composite
	err := NewComposite(host, fakeEngine{name: "solo", ran: &ran}).Backtest(context.Background(), &BacktestEnv{})
	if err == nil || !strings.Contains(err.Error(), "cannot replay alongside") {
		t.Fatalf("non-guest accepted: %v", err)
	}
	// separate and custom sinks are refused for a mixed run
	if err := composite.Backtest(context.Background(), &BacktestEnv{Options: RunOptions{Separate: true}}); err == nil {
		t.Fatal("--separate accepted for a composite")
	}
	if err := composite.Backtest(context.Background(), &BacktestEnv{Factory: func(context.Context, runner.Config, bool) (runner.Sink, func() error, error) { return nil, nil, nil }}); err == nil {
		t.Fatal("custom sink accepted for a composite")
	}
}

func TestClaimAccountsReplacesPlanned(t *testing.T) {
	env := &LiveEnv{Plan: EnginePlan{Engine: "x", Accounts: []string{"a"}}}
	env.claimAccounts("x", []string{"b", "c"})
	if !slices.Equal(env.Plan.Accounts, []string{"b", "c"}) {
		t.Fatalf("standalone claim: %v", env.Plan.Accounts)
	}
	env = &LiveEnv{Plan: EnginePlan{Engine: "h+g", Accounts: []string{"a", "c"}, Parts: []EnginePlan{{Engine: "h", Accounts: []string{"a"}}, {Engine: "g", Accounts: []string{"c"}}}}}
	env.claimAccounts("h", []string{"a", "c"})
	if !slices.Equal(env.Plan.Accounts, []string{"a", "c"}) || len(env.Plan.Parts[1].Accounts) != 0 {
		t.Fatalf("composite claim: %+v", env.Plan)
	}
}

type fakeLiveEngine struct {
	fakeEngine
	prepared *int
}

func (f fakeLiveEngine) PrepareLive(*LiveEnv) error {
	*f.prepared++
	return errFakePrepare
}
func (fakeLiveEngine) BindLive(context.Context, *LiveEnv, string) error { return nil }

var errFakePrepare = errors.New("fake engine refused the run")

// A registered engine drives the live driver: PrepareLive runs before any session or resource exists, and an
// engine without LiveEngine is refused.
func TestRunLiveDrivesRegisteredEngine(t *testing.T) {
	var ran []string
	prepared := 0
	live := fakeLiveEngine{fakeEngine{name: "fake", ran: &ran}, &prepared}
	err := runLive(context.Background(), &LiveEnv{engine: live, Plan: EnginePlan{Engine: "fake", Accounts: []string{"a"}}})
	if !errors.Is(err, errFakePrepare) || prepared != 1 || len(ran) != 0 {
		t.Fatalf("driver skipped PrepareLive: err=%v prepared=%d ran=%v", err, prepared, ran)
	}
	err = runLive(context.Background(), &LiveEnv{engine: fakeEngine{name: "plain", ran: &ran}})
	if err == nil || !strings.Contains(err.Error(), "does not support live") {
		t.Fatalf("non-live engine accepted: %v", err)
	}
}

// An engine installed with RegisterEngine is selectable from YAML: config recognises the names the registry
// installed instead of a fixed pair. An unregistered name stays an open strategy key of a time-series policy.
func TestRegisteredEngineIsSelectableFromConfig(t *testing.T) {
	const name = "stat_arb_test_engine"
	yaml := "base_currency: USDT\nmarkets: {crypto: {venue: binance, type: linear}}\ntime_start: '20240101'\ntime_end: '20240201'\n" +
		"run_policy:\n  - {name: Demo, engine: " + name + ", id: demo}\n"
	load := func() *config.RunPolicyConfig {
		spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, ConfigData: yaml}, false)
		if err != nil {
			t.Fatal(err)
		}
		return spec.View().Policies[0]
	}
	if _, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, ConfigData: yaml}, false); err == nil ||
		!strings.Contains(err.Error(), "unsupported engine") {
		t.Fatalf("an unregistered engine name must be rejected: %v", err)
	}
	var ran []string
	if err := RegisterEngine(name, fakeEngine{name: name, ran: &ran}); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = engineRegistry.Unregister(name)
		_ = config.UnregisterEngineName(name)
	})
	if p := load(); !p.ExplicitEngine || p.EngineKind() != name || p.StrategyID != "demo" {
		t.Fatalf("a registered engine must be selected from YAML: %+v", p)
	}
	if err := RegisterEngine(name, fakeEngine{name: name, ran: &ran}); err == nil {
		t.Fatal("duplicate registration accepted")
	}
	if config.KnownEngine("nope") || !config.KnownEngine(config.EngineFactor) {
		t.Fatal("KnownEngine must answer for registered names only")
	}
}
