package runner

import (
	"encoding/json"
	"errors"
	"fmt"
)

func featureMap(m map[string]float64) map[string]any {
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = finiteOrNil(v)
	}
	return out
}

// scriptFilterInput exports PairFilterContext. NaN/Inf become null so
// "unavailable" stays distinguishable from 0.
func scriptFilterInput(c PairFilterContext) map[string]any {
	return map[string]any{
		"decisionTime": c.DecisionTime, "y": c.Pair.Y, "x": c.Pair.X,
		"proposedSide": int64(c.ProposedSide), "z": finiteOrNil(c.Z), "beta": finiteOrNil(c.Beta),
		"halfLife": finiteOrNil(c.HalfLife), "rollingCorr": finiteOrNil(c.RollingCorr),
		"hurst": finiteOrNil(c.Hurst), "spreadRSI": finiteOrNil(c.SpreadRSI),
		"copulaProbYGivenX": finiteOrNil(c.CopulaProbYGivenX), "copulaProbXGivenY": finiteOrNil(c.CopulaProbXGivenY),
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
func NewScriptEntryFilter(ref ScriptRef, opts ScriptHookOptions) (func(PairFilterContext) bool, *ScriptHookAudit, error) {
	if err := ref.validate(ScriptSlotEntryFilter); err != nil {
		return nil, nil, err
	}
	if err := opts.validate(); err != nil {
		return nil, nil, err
	}
	identity, err := ScriptHookIdentity(ref, opts)
	if err != nil {
		return nil, nil, err
	}
	audit := newScriptAudit(ref)
	return scriptEntryFilter(ref, opts, identity, audit), audit, nil
}

func scriptEntryFilter(ref ScriptRef, opts ScriptHookOptions, identity string, audit *ScriptHookAudit) func(PairFilterContext) bool {
	failAllow := opts.OnError == ScriptOnErrorAllow
	return func(c PairFilterContext) bool {
		subject := c.Pair.Y + "/" + c.Pair.X
		raw, err := callPure(ref, opts, identity, c.DecisionTime, subject, scriptFilterInput(c))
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
			audit.record(allow, &ScriptHookEvent{c.DecisionTime, subject, "error", err.Error(), action})
			return allow
		}
		audit.record(allow, nil)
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
func RegisterScriptPairs(rg *Registry, base string, ref ScriptRef, opts ScriptHookOptions, build func(*Params) (PairsSpec, error)) (string, *ScriptHookAudit, error) {
	return registerScriptPairs(rg, base, ref, opts, build, func(n string, b func(*Params) (PairsSpec, error)) error { return RegisterPairs(rg, n, b) })
}

// RegisterScriptRollingPairs is RegisterScriptPairs for RegisterRollingPairs.
func RegisterScriptRollingPairs(rg *Registry, base string, ref ScriptRef, opts ScriptHookOptions, build func(*Params) (RollingPairsSpec, error)) (string, *ScriptHookAudit, error) {
	return registerScriptPairs(rg, base, ref, opts, build, func(n string, b func(*Params) (RollingPairsSpec, error)) error { return RegisterRollingPairs(rg, n, b) })
}

type pairsSpecLike interface{ PairsSpec | RollingPairsSpec }

func registerScriptPairs[S pairsSpecLike](rg *Registry, base string, ref ScriptRef, opts ScriptHookOptions, build func(*Params) (S, error), register func(string, func(*Params) (S, error)) error) (string, *ScriptHookAudit, error) {
	if base == "" || build == nil {
		return "", nil, errors.New("runner: script pairs needs base name and build function")
	}
	if err := ref.validate(ScriptSlotEntryFilter); err != nil {
		return "", nil, err
	}
	if err := opts.validate(); err != nil {
		return "", nil, err
	}
	identity, err := ScriptHookIdentity(ref, opts)
	if err != nil {
		return "", nil, err
	}
	name := base + "-js-" + identity[:12]
	audit := newScriptAudit(ref)
	audit, existed, err := rg.claimScriptName(name, identity, audit)
	if err != nil || existed {
		return name, audit, err
	}
	wrapped := func(p *Params) (S, error) {
		markScriptParamsUsed(p, ref)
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
		rg.releaseScriptName(name)
		return "", nil, err
	}
	return name, audit, nil
}
