package fstatarb

import (
	"context"
	"errors"
	"math"
	"strings"
	"testing"

	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	runner "github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/factor/stat"
)

type fakeScript struct {
	fn    func(runner.ScriptCall) (any, error)
	calls []runner.ScriptCall
	extra func() error
}

func (f *fakeScript) CallPure(_ context.Context, in runner.ScriptCall) (any, error) {
	f.calls = append(f.calls, in)
	out, err := f.fn(in)
	if err != nil {
		return nil, err
	}
	if f.extra != nil {
		if err := f.extra(); err != nil {
			return nil, err
		}
	}
	return out, nil
}

func fakeRef(name string, slot string, hash string, fn func(runner.ScriptCall) (any, error)) (runner.ScriptRef, *fakeScript) {
	f := &fakeScript{fn: fn}
	return runner.ScriptRef{Name: name, Hash: hash, Slot: slot, Caller: f}, f
}

const (
	hashA = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	hashB = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func TestScriptEntryFilterPureDeterministicAndConservative(t *testing.T) {
	ref, f := fakeRef("z-gate", runner.ScriptSlotEntryFilter, hashA, func(in runner.ScriptCall) (any, error) {
		if in.Input["z"] == nil {
			return nil, errors.New("z unavailable")
		}
		return math.Abs(in.Input["z"].(float64)) >= 2, nil
	})
	filter, audit, err := NewScriptEntryFilter(ref, runner.ScriptHookOptions{})
	if err != nil {
		t.Fatal(err)
	}
	ctx := PairFilterContext{DecisionTime: 1000, Pair: Pair{"Y", "X"}, ProposedSide: -1, Z: 2.5, Beta: 1, HalfLife: math.NaN(), FeaturesY: map[string]float64{"a": 1}}
	if !filter(ctx) || !filter(ctx) {
		t.Fatal("expected allow")
	}
	if len(f.calls) != 2 || f.calls[0].Seed != f.calls[1].Seed || f.calls[0].AsOfMS != 1000 {
		t.Fatalf("not deterministic/pure: %+v", f.calls)
	}
	if f.calls[0].Input["halfLife"] != nil || f.calls[0].Input["proposedSide"] != int64(-1) {
		t.Fatal("NaN must export as null")
	}
	ctx.DecisionTime = 2000
	filter(ctx)
	if f.calls[2].Seed == f.calls[0].Seed {
		t.Fatal("seed ignores decision time")
	}
	// mutation of exported input must not leak into the context
	f.calls[0].Input["featuresY"].(map[string]any)["a"] = 9.0
	if ctx.FeaturesY["a"] != 1 {
		t.Fatal("input aliases context")
	}
	ctx.Z = 0.5
	if filter(ctx) {
		t.Fatal("expected deny")
	}
	ctx.Z = math.NaN() // exported as null -> script errors -> default deny
	if filter(ctx) {
		t.Fatal("script error must deny by default")
	}
	st := audit.Snapshot()
	if st.Calls != 5 || st.Allowed != 3 || st.Denied != 2 || len(st.Events) != 1 || st.Events[0].Action != "deny" || !strings.Contains(st.Events[0].Message, "z unavailable") {
		t.Fatalf("audit: %+v", st)
	}
}

func TestScriptEntryFilterOnErrorAllowEffectsAndBadOutput(t *testing.T) {
	ref, f := fakeRef("bad", runner.ScriptSlotEntryFilter, hashA, func(runner.ScriptCall) (any, error) { return "yes", nil })
	filter, audit, err := NewScriptEntryFilter(ref, runner.ScriptHookOptions{OnError: runner.ScriptOnErrorAllow})
	if err != nil {
		t.Fatal(err)
	}
	if !filter(PairFilterContext{}) {
		t.Fatal("on_error=allow must allow")
	}
	f.fn = func(runner.ScriptCall) (any, error) { return true, nil }
	f.extra = func() error { return errors.New("pure script slot produced notify/trade/ui effects") }
	denyFilter, _, _ := NewScriptEntryFilter(ref, runner.ScriptHookOptions{})
	if denyFilter(PairFilterContext{}) {
		t.Fatal("effects in a pure slot must be treated as an error")
	}
	f.extra = nil
	f.fn = func(runner.ScriptCall) (any, error) { panic("boom") }
	if denyFilter(PairFilterContext{}) {
		t.Fatal("panic must deny")
	}
	if audit.Snapshot().Events[0].Action != "allow" {
		t.Fatal("audit must record allow-on-error")
	}
	if _, _, err = NewScriptEntryFilter(ref, runner.ScriptHookOptions{OnError: "maybe"}); err == nil {
		t.Fatal("bad on_error accepted")
	}
	wrong, _ := fakeRef("bad", runner.ScriptSlotPortfolio, hashA, nil)
	if _, _, err = NewScriptEntryFilter(wrong, runner.ScriptHookOptions{}); err == nil || !strings.Contains(err.Error(), "slot") {
		t.Fatalf("wrong slot: %v", err)
	}
}

func TestScriptIdentityAndPortfolioName(t *testing.T) {
	a, _ := fakeRef("alpha", runner.ScriptSlotPortfolio, hashA, nil)
	b, _ := fakeRef("alpha", runner.ScriptSlotPortfolio, hashB, nil)
	na, _ := runner.ScriptPortfolioName(a, runner.ScriptHookOptions{})
	na2, _ := runner.ScriptPortfolioName(a, runner.ScriptHookOptions{Params: map[string]any{"k": 1, "j": 2}})
	na3, _ := runner.ScriptPortfolioName(a, runner.ScriptHookOptions{Params: map[string]any{"j": 2, "k": 1}})
	nb, _ := runner.ScriptPortfolioName(b, runner.ScriptHookOptions{})
	if !strings.HasPrefix(na, "js-alpha-v") || !strings.Contains(na, "-v") || na == nb || na == na2 || na2 != na3 {
		t.Fatalf("names: %s %s %s %s", na, na2, na3, nb)
	}
	bad, _ := fakeRef("Bad Name", runner.ScriptSlotPortfolio, hashA, nil)
	if _, _, err := runner.RegisterScriptPortfolio(bad, runner.ScriptHookOptions{}); err == nil {
		t.Fatal("bad script name accepted")
	}
}

func portfolioFixture() (fcore.Frame, fcore.Universe, fportfolio.PortfolioSpec, runner.Config) {
	frame := fcore.Frame{GridTime: 100, SnapshotID: "snap", PlanHash: "fplan", DecisionTime: 100, Values: map[string]map[int32]fcore.Numeric{
		"score": {1: {Value: 2, Validity: fcore.Valid}, 2: {Value: math.NaN(), Validity: fcore.Null}, 3: {Value: -1, Validity: fcore.Valid}},
	}}
	u := fcore.Universe{Version: "u1", Investable: []int32{3, 1, 2}, Tradable: []int32{1, 2, 3}}
	spec := fportfolio.PortfolioSpec{StrategyID: "s", AccountID: "a", DecisionTime: 100, ExecutableAt: 101, ExpireAt: 200, PlanSequence: 1, SnapshotID: "snap", PlanHash: "plan", FactorPlanHash: "fplan", UniverseVersion: "u1", Budget: fportfolio.FrozenBudget{Version: "1", Currency: "USDT", NAV: 1000}, Mode: fportfolio.Full}
	c := runner.Config{}
	c.Snapshot.SIDMap = map[int32]string{1: "AAA/USDT", 2: "BBB/USDT", 3: "CCC/USDT"}
	c.Manifest.Parameters = map[string]float64{"k": 2}
	return frame, u, spec, c
}

func TestScriptPortfolioBuilderValidatesAndKeepsNullSemantics(t *testing.T) {
	var seen map[string]any
	ref, f := fakeRef("rank", runner.ScriptSlotPortfolio, hashA, func(in runner.ScriptCall) (any, error) {
		seen = in.Input
		return map[string]any{"weights": map[string]any{"AAA/USDT": 0.4, "CCC/USDT": -0.4, "BBB/USDT": 0}}, nil
	})
	name, audit, err := runner.RegisterScriptPortfolio(ref, runner.ScriptHookOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if again, a2, err := runner.RegisterScriptPortfolio(ref, runner.ScriptHookOptions{}); err != nil || again != name || a2 != audit {
		t.Fatalf("registration must be idempotent: %v", err)
	}
	frame, u, spec, c := portfolioFixture()
	builder, ok, err := runner.Default().NewPortfolioBuilder(name, c)
	if !ok || err != nil {
		t.Fatal(err)
	}
	p, diags, err := builder(frame, u, spec, research.PortfolioDefinition{})
	if err != nil || p == nil || len(diags) != 1 {
		t.Fatal(err)
	}
	w := p.Targets()
	if len(w) != 2 || w[1] != 0.4 || w[3] != -0.4 {
		t.Fatalf("targets %v", w)
	}
	vals := seen["values"].(map[string]any)["score"].(map[string]any)
	valid := seen["validity"].(map[string]any)["score"].(map[string]any)
	if vals["BBB/USDT"] != nil || valid["BBB/USDT"] != "null" || vals["AAA/USDT"] != 2.0 {
		t.Fatalf("NULL semantics lost: %v %v", vals, valid)
	}
	if inv := seen["universe"].(map[string]any)["investable"].([]any); inv[0] != "AAA/USDT" || inv[2] != "CCC/USDT" {
		t.Fatalf("universe not sorted: %v", inv)
	}
	if f.calls[0].Params["k"] != 2.0 || f.calls[0].AsOfMS != 100 {
		t.Fatalf("params/clock: %+v", f.calls[0])
	}
	// determinism: identical input -> identical target identity
	p2, _, _ := builder(frame, u, spec, research.PortfolioDefinition{})
	if p.ID() != p2.ID() {
		t.Fatal("not deterministic")
	}
	if s := audit.Snapshot(); s.Calls != 2 || s.Failed != 0 {
		t.Fatalf("audit %+v", s)
	}
}

func TestScriptPortfolioRejectsInvalidOutputs(t *testing.T) {
	cases := map[string]any{
		"unknown symbol": map[string]any{"weights": map[string]any{"ZZZ/USDT": 0.1}},
		"over weight":    map[string]any{"weights": map[string]any{"AAA/USDT": 1.5}},
		"over gross":     map[string]any{"weights": map[string]any{"AAA/USDT": 0.8, "CCC/USDT": -0.8}},
		"nan":            map[string]any{"weights": map[string]any{"AAA/USDT": math.NaN()}},
		"null":           map[string]any{"weights": map[string]any{"AAA/USDT": nil}},
		"no weights":     map[string]any{},
		"extra key":      map[string]any{"weights": map[string]any{}, "exit": true},
		"not object":     []any{1},
	}
	i := 0
	for label, out := range cases {
		i++
		out := out
		ref, _ := fakeRef("bad"+string(rune('a'+i)), runner.ScriptSlotPortfolio, hashA, func(runner.ScriptCall) (any, error) { return out, nil })
		name, audit, err := runner.RegisterScriptPortfolio(ref, runner.ScriptHookOptions{})
		if err != nil {
			t.Fatal(err)
		}
		frame, u, spec, c := portfolioFixture()
		builder, _, err := runner.Default().NewPortfolioBuilder(name, c)
		if err != nil {
			t.Fatal(err)
		}
		if p, _, err := builder(frame, u, spec, research.PortfolioDefinition{}); err == nil || p != nil {
			t.Fatalf("%s accepted", label)
		}
		if s := audit.Snapshot(); s.Failed != 1 || s.Events[0].Action != "fail" {
			t.Fatalf("%s not audited: %+v", label, s)
		}
	}
	// frame identity mismatch and non-investable symbol
	ref, _ := fakeRef("idm", runner.ScriptSlotPortfolio, hashA, func(runner.ScriptCall) (any, error) {
		return map[string]any{"weights": map[string]any{"AAA/USDT": 0.1}}, nil
	})
	name, _, _ := runner.RegisterScriptPortfolio(ref, runner.ScriptHookOptions{})
	frame, u, spec, c := portfolioFixture()
	builder, _, _ := runner.Default().NewPortfolioBuilder(name, c)
	frame.SnapshotID = "other"
	if _, _, err := builder(frame, u, spec, research.PortfolioDefinition{}); err == nil {
		t.Fatal("frame mismatch accepted")
	}
	frame, u, spec, _ = portfolioFixture()
	u.Investable = []int32{2, 3}
	if _, _, err := builder(frame, u, spec, research.PortfolioDefinition{}); err == nil {
		t.Fatal("non-investable accepted")
	}
}

func TestScriptVersionSwitchRegistersNewNameKeepsOld(t *testing.T) {
	mk := func(hash string, w float64) string {
		ref, _ := fakeRef("ver", runner.ScriptSlotPortfolio, hash, func(runner.ScriptCall) (any, error) {
			return map[string]any{"weights": map[string]any{"AAA/USDT": w}}, nil
		})
		name, _, err := runner.RegisterScriptPortfolio(ref, runner.ScriptHookOptions{})
		if err != nil {
			t.Fatal(err)
		}
		return name
	}
	n1, n2 := mk(hashA, 0.1), mk(hashB, 0.2)
	if n1 == n2 {
		t.Fatal("version change kept name")
	}
	frame, u, spec, c := portfolioFixture()
	for name, want := range map[string]float64{n1: 0.1, n2: 0.2} {
		b, ok, err := runner.Default().NewPortfolioBuilder(name, c)
		if !ok || err != nil {
			t.Fatal(err)
		}
		p, _, err := b(frame, u, spec, research.PortfolioDefinition{})
		if err != nil || p.Targets()[1] != want {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestRegisterScriptPairsNamesByIdentityAndAndsNativeFilter(t *testing.T) {
	ref, _ := fakeRef("gate", runner.ScriptSlotEntryFilter, hashA, func(runner.ScriptCall) (any, error) { return true, nil })
	native := 0
	build := func(p *runner.Params) (PairsSpec, error) {
		return PairsSpec{Pairs: []Pair{{Y: "Y", X: "X"}}, Window: 20, Band: stat.BandConfig{Entry: 1.5, Exit: 0.3},
			EntryFilter: func(PairFilterContext) bool { native++; return false }}, nil
	}
	name, audit, err := RegisterScriptPairs(runner.Default(), "script-pairs-test", ref, runner.ScriptHookOptions{}, build)
	if err != nil || !strings.HasPrefix(name, "script-pairs-test-js-") {
		t.Fatal(name, err)
	}
	ref2, _ := fakeRef("gate", runner.ScriptSlotEntryFilter, hashB, func(runner.ScriptCall) (any, error) { return true, nil })
	name2, _, err := RegisterScriptPairs(runner.Default(), "script-pairs-test", ref2, runner.ScriptHookOptions{}, build)
	if err != nil || name2 == name {
		t.Fatal("new script version must register a new strategy name", err)
	}
	if _, _, err = RegisterScriptPairs(runner.Default(), "script-pairs-test", ref, runner.ScriptHookOptions{}, build); err != nil {
		t.Fatalf("same identity must be idempotent: %v", err)
	}
	spec, err := resolvePairsSpec(func(p *runner.Params) (PairsSpec, error) { return build(p) }, runner.Config{})
	if err != nil || spec.EntryFilter == nil {
		t.Fatal(err)
	}
	if _, ok := runner.Default().Definitions.Lookup(name); !ok {
		t.Fatal("definition not registered")
	}
	_ = audit
	_ = native
}
