package fstatarb

import (
	"encoding/json"
	"errors"
	"fmt"

	runner "github.com/banbox/banbot/factor/runner"
)

func featureMap(m map[string]float64) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = runner.FiniteOrNil(v)
	}
	return out
}

// scriptFilterInput exports PairFilterContext. NaN/Inf become null so
// "unavailable" stays distinguishable from 0.
func scriptFilterInput(c PairFilterContext) map[string]any {
	return map[string]any{
		"decisionTime": c.DecisionTime, "y": c.Pair.Y, "x": c.Pair.X,
		"proposedSide": int64(c.ProposedSide), "z": runner.FiniteOrNil(c.Z), "beta": runner.FiniteOrNil(c.Beta),
		"halfLife": runner.FiniteOrNil(c.HalfLife), "rollingCorr": runner.FiniteOrNil(c.RollingCorr),
		"hurst": runner.FiniteOrNil(c.Hurst), "spreadRSI": runner.FiniteOrNil(c.SpreadRSI),
		"copulaProbYGivenX": runner.FiniteOrNil(c.CopulaProbYGivenX), "copulaProbXGivenY": runner.FiniteOrNil(c.CopulaProbXGivenY),
		"featuresY": featureMap(c.FeaturesY), "featuresX": featureMap(c.FeaturesX),
	}
}

func scriptBool(raw any) (bool, error) {
	if b, ok := raw.(bool); ok {
		return b, nil
	}
	enc, err := json.Marshal(raw)
	var b bool
	if err == nil {
		err = json.Unmarshal(enc, &b)
	}
	if err != nil {
		return false, fmt.Errorf("allow(ctx) must return a boolean, got %T", raw)
	}
	return b, nil
}

// NewScriptEntryFilter adapts an entry_filter script to PairsSpec.EntryFilter.
// It is evaluated only when a flat pair would open, so exits are never blocked.
// A script error, timeout, effect or non-boolean return denies the entry
// (default) or allows it (opts.OnError="allow"), and is always recorded in the
// returned audit.
func NewScriptEntryFilter(ref runner.ScriptRef, opts runner.ScriptHookOptions) (func(PairFilterContext) bool, *runner.ScriptHookAudit, error) {
	if err := ref.Validate(runner.ScriptSlotEntryFilter); err != nil {
		return nil, nil, err
	}
	if err := opts.Validate(); err != nil {
		return nil, nil, err
	}
	identity, err := runner.ScriptHookIdentity(ref, opts)
	if err != nil {
		return nil, nil, err
	}
	audit := runner.NewScriptAudit(ref)
	return scriptEntryFilter(ref, opts, identity, audit), audit, nil
}

func scriptEntryFilter(ref runner.ScriptRef, opts runner.ScriptHookOptions, identity string, audit *runner.ScriptHookAudit) func(PairFilterContext) bool {
	failAllow := opts.OnError == runner.ScriptOnErrorAllow
	return func(c PairFilterContext) bool {
		subject := c.Pair.Y + "/" + c.Pair.X
		raw, err := runner.CallPure(ref, opts, identity, c.DecisionTime, subject, scriptFilterInput(c))
		var allow bool
		if err == nil {
			allow, err = scriptBool(raw)
		}
		if err != nil {
			allow = failAllow
			action := "deny"
			if allow {
				action = "allow"
			}
			audit.Record(allow, &runner.ScriptHookEvent{DecisionTime: c.DecisionTime, Subject: subject, Kind: "error", Message: err.Error(), Action: action})
			return allow
		}
		audit.Record(allow, nil)
		return allow
	}
}

func andEntryFilter(native, scripted func(PairFilterContext) bool) func(PairFilterContext) bool {
	if native == nil {
		return scripted
	}
	return func(c PairFilterContext) bool { return native(c) && scripted(c) }
}

// RegisterScriptPairs registers `base` as a fixed-pairs strategy whose
// EntryFilter is the script, under the name base+"-js-"+identity12. Put that
// returned name in YAML `definition`. Another script version registers another
// name, so earlier positions and archives stay bound to the version that opened
// them. An existing spec.EntryFilter is ANDed before the script.
func RegisterScriptPairs(rg *runner.Registry, base string, ref runner.ScriptRef, opts runner.ScriptHookOptions, build func(*runner.Params) (PairsSpec, error)) (string, *runner.ScriptHookAudit, error) {
	return registerScriptPairs(rg, base, ref, opts, build, func(n string, b func(*runner.Params) (PairsSpec, error)) error { return RegisterPairs(rg, n, b) })
}

// RegisterScriptRollingPairs is RegisterScriptPairs for RegisterRollingPairs.
func RegisterScriptRollingPairs(rg *runner.Registry, base string, ref runner.ScriptRef, opts runner.ScriptHookOptions, build func(*runner.Params) (RollingPairsSpec, error)) (string, *runner.ScriptHookAudit, error) {
	return registerScriptPairs(rg, base, ref, opts, build, func(n string, b func(*runner.Params) (RollingPairsSpec, error)) error {
		return RegisterRollingPairs(rg, n, b)
	})
}

type pairsSpecLike interface{ PairsSpec | RollingPairsSpec }

func registerScriptPairs[S pairsSpecLike](rg *runner.Registry, base string, ref runner.ScriptRef, opts runner.ScriptHookOptions, build func(*runner.Params) (S, error), register func(string, func(*runner.Params) (S, error)) error) (string, *runner.ScriptHookAudit, error) {
	if base == "" || build == nil {
		return "", nil, errors.New("runner: script pairs needs base name and build function")
	}
	if err := ref.Validate(runner.ScriptSlotEntryFilter); err != nil {
		return "", nil, err
	}
	if err := opts.Validate(); err != nil {
		return "", nil, err
	}
	identity, err := runner.ScriptHookIdentity(ref, opts)
	if err != nil {
		return "", nil, err
	}
	name := base + "-js-" + identity[:12]
	audit := runner.NewScriptAudit(ref)
	audit, existed, err := rg.ClaimScriptName(name, identity, audit)
	if err != nil || existed {
		return name, audit, err
	}
	wrapped := func(p *runner.Params) (S, error) {
		runner.MarkScriptParamsUsed(p, ref)
		spec, err := build(p)
		if err != nil {
			return spec, err
		}
		filter := scriptEntryFilter(ref, opts, identity, audit)
		switch s := any(&spec).(type) {
		case *PairsSpec:
			s.EntryFilter = andEntryFilter(s.EntryFilter, filter)
		case *RollingPairsSpec:
			s.EntryFilter = andEntryFilter(s.EntryFilter, filter)
		}
		return spec, nil
	}
	if err := register(name, wrapped); err != nil {
		rg.ReleaseScriptName(name)
		return "", nil, err
	}
	return name, audit, nil
}
