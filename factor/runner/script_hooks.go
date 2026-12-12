package runner

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/banbox/banbot/utils"
	"maps"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/factor"
	"github.com/banbox/banbot/factor/research"
)

// Script hooks adapt sandboxed scripts (package script) to the two stateless
// factor extension points that are safe to script:
//
//   - slot entry_filter -> PairsSpec/RollingPairsSpec.EntryFilter (allow(ctx) -> bool)
//   - slot portfolio    -> a versioned PortfolioFactory (build(ctx) -> {weights})
//
// Both slots are Pure: no capability is granted (no notify/trade/kv/net/data),
// effects are never dispatched, the logical clock is the decision time and the
// random seed is derived from the script identity and decision, so the same
// inputs always give the same output. Scalar factors and exit logic are NOT
// scriptable: factor columns stay in factor/expr (vectorized, PIT) and exits
// stay with the pair/portfolio state machines.

// Script slots of the hooks (the names ScriptSlotEntryFilter / ScriptSlotPortfolio carry).
const (
	ScriptSlotEntryFilter = "entry_filter"
	ScriptSlotPortfolio   = "portfolio"
)

// ScriptCall is one decision-time call of a pure script: no capability is granted and the clock and seed are
// fixed by the caller.
type ScriptCall struct {
	Slot    string
	Input   map[string]any
	Params  map[string]any
	AsOfMS  int64
	Seed    int64
	Timeout time.Duration
}

// ScriptCaller runs a script for the hooks. The implementation lives above the runner (script/hosts) and must
// run the script as a dry run and fail when it produced notify/trade/ui effects; the runner never imports the
// script package.
type ScriptCaller interface {
	CallPure(ctx context.Context, call ScriptCall) (output any, err error)
}

// ScriptRef identifies one immutable compiled script version.
type ScriptRef struct {
	Name   string
	Hash   string         // sha256 hex of normalized source+meta (script.Program.Hash)
	Slot   string         // meta.slot of the script
	Params map[string]any // meta.params: the declared parameter names (values are overridden by ScriptHookOptions.Params)
	Caller ScriptCaller
}

const (
	ScriptOnErrorDeny  = "deny"  // entry_filter default: an erroring script blocks new entries
	ScriptOnErrorAllow = "allow" // explicit opt-in: an erroring script lets entries through
	scriptEventKeep    = 64
	scriptNameMax      = 48
)

var scriptNameRE = regexp.MustCompile(`^[a-z0-9][a-z0-9_.]*(-[a-z0-9_.]+)*$`)

// ScriptHookOptions are hashed into the strategy identity (registered name).
type ScriptHookOptions struct {
	// Params override meta.params; must be JSON-encodable and finite.
	Params map[string]any
	// OnError applies to entry_filter only: "deny" (default) or "allow".
	// Portfolio hooks always fail the decision on a script error.
	OnError string
	// Timeout overrides the slot's default per-call budget (0 = default).
	Timeout time.Duration
	// MaxGross bounds sum(|weight|) of a portfolio output (default 1 = 100% NAV).
	MaxGross float64
	// MaxWeight bounds one |weight| (default MaxGross).
	MaxWeight float64
}

// ScriptHookEvent is one audited anomaly (error, timeout, invalid output).
type ScriptHookEvent struct {
	DecisionTime int64
	Subject      string // pair "Y/X" or portfolio builder name
	Kind         string // error | invalid_output | effects
	Message      string
	Action       string // deny | allow | fail
}

// ScriptHookAudit counts calls and keeps the last failures. Safe for concurrent use.
type ScriptHookAudit struct {
	mu                             sync.Mutex
	script, hash                   string
	calls, allowed, denied, failed int64
	events                         []ScriptHookEvent
}

type ScriptHookStats struct {
	Script, Hash                   string
	Calls, Allowed, Denied, Failed int64
	Events                         []ScriptHookEvent
}

func (a *ScriptHookAudit) Snapshot() ScriptHookStats {
	a.mu.Lock()
	defer a.mu.Unlock()
	return ScriptHookStats{a.script, a.hash, a.calls, a.allowed, a.denied, a.failed, slices.Clone(a.events)}
}

func (a *ScriptHookAudit) record(allowed bool, ev *ScriptHookEvent) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.calls++
	if allowed {
		a.allowed++
	} else {
		a.denied++
	}
	if ev != nil {
		if ev.Action == "fail" {
			a.failed++
		}
		if len(a.events) >= scriptEventKeep {
			a.events = append(a.events[:0], a.events[1:]...)
		}
		a.events = append(a.events, *ev)
	}
}

func newScriptAudit(ref ScriptRef) *ScriptHookAudit {
	return &ScriptHookAudit{script: ref.Name, hash: ref.Hash}
}

func (r ScriptRef) validate(slot string) error {
	if r.Caller == nil {
		return errors.New("runner: script hook needs a compiled script caller")
	}
	if r.Slot != slot {
		return fmt.Errorf("runner: script %q has slot %q, this hook needs slot %q (set meta.slot)", r.Name, r.Slot, slot)
	}
	if len(r.Name) > scriptNameMax || !scriptNameRE.MatchString(r.Name) {
		return fmt.Errorf("runner: script name %q must be lowercase [a-z0-9_.-] and at most %d chars", r.Name, scriptNameMax)
	}
	if _, err := hex.DecodeString(r.Hash); err != nil || len(r.Hash) < 16 {
		return fmt.Errorf("runner: script %q needs its content hash (script.Program.Hash)", r.Name)
	}
	return nil
}

func (o ScriptHookOptions) validate() error {
	switch o.OnError {
	case "", ScriptOnErrorDeny, ScriptOnErrorAllow:
	default:
		return fmt.Errorf("runner: script on_error %q must be %q or %q", o.OnError, ScriptOnErrorDeny, ScriptOnErrorAllow)
	}
	if o.Timeout < 0 {
		return errors.New("runner: script timeout must not be negative")
	}
	for _, v := range []float64{o.MaxGross, o.MaxWeight} {
		if v < 0 || !utils.IsFinite(v) {
			return errors.New("runner: script max_gross/max_weight must be finite and non-negative")
		}
	}
	if _, err := json.Marshal(o.Params); err != nil {
		return fmt.Errorf("runner: script params must be finite JSON values: %w", err)
	}
	return nil
}

func (o ScriptHookOptions) maxGross() float64 {
	if o.MaxGross > 0 {
		return o.MaxGross
	}
	return 1
}

func (o ScriptHookOptions) maxWeight() float64 {
	if o.MaxWeight > 0 {
		return o.MaxWeight
	}
	return o.maxGross()
}

// ScriptHookIdentity hashes script content plus every option that changes behavior.
// json.Marshal sorts map keys, so the digest is order independent.
func ScriptHookIdentity(ref ScriptRef, opts ScriptHookOptions) (string, error) {
	raw, err := json.Marshal(struct {
		Slot                string
		Hash                string
		Params              map[string]any
		OnError             string
		Timeout             int64
		MaxGross, MaxWeight float64
	}{ref.Slot, ref.Hash, opts.Params, defaultStr(opts.OnError, ScriptOnErrorDeny), int64(opts.Timeout), opts.maxGross(), opts.maxWeight()})
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:]), nil
}

func defaultStr(v, d string) string {
	if v == "" {
		return d
	}
	return v
}

// ScriptPortfolioName is the registered builder name, "js-<name>-v<identity12>".
// A new script version or option set always yields a new name, so positions
// opened under an older version keep restoring with that version.
func ScriptPortfolioName(ref ScriptRef, opts ScriptHookOptions) (string, error) {
	id, err := ScriptHookIdentity(ref, opts)
	if err != nil {
		return "", err
	}
	return "js-" + ref.Name + "-v" + id[:12], nil
}

func scriptSeed(identity string, decision int64, subject string) int64 {
	sum := sha256.Sum256([]byte(identity + "|" + strconv.FormatInt(decision, 10) + "|" + subject))
	return int64(binary.BigEndian.Uint64(sum[:8]) &^ (1 << 63))
}

// callPure invokes a pure slot: no capabilities, effects captured not
// dispatched, deterministic clock and seed. A panic is converted to an error.
func callPure(ref ScriptRef, opts ScriptHookOptions, identity string, asOf int64, subject string, input map[string]any) (out any, err error) {
	defer func() {
		if r := recover(); r != nil {
			out, err = nil, fmt.Errorf("script %q panicked: %v", ref.Name, r)
		}
	}()
	params := map[string]any(nil)
	if len(opts.Params) > 0 {
		params = maps.Clone(opts.Params)
	}
	out, err = ref.Caller.CallPure(context.Background(), ScriptCall{
		Slot: ref.Slot, Input: input, Params: params,
		AsOfMS: asOf, Seed: scriptSeed(identity, asOf, subject), Timeout: opts.Timeout,
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

func finiteOrNil(v float64) any {
	if !utils.IsFinite(v) {
		return nil
	}
	return v
}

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

var scriptRegistrations = struct {
	sync.Mutex
	byName map[string]scriptRegistration
}{byName: map[string]scriptRegistration{}}

type scriptRegistration struct {
	identity string
	audit    *ScriptHookAudit
}

// claimScriptName makes registration idempotent for the same identity and
// rejects a 12-hex-prefix collision between different identities.
func claimScriptName(name, identity string, audit *ScriptHookAudit) (*ScriptHookAudit, bool, error) {
	scriptRegistrations.Lock()
	defer scriptRegistrations.Unlock()
	if prior, ok := scriptRegistrations.byName[name]; ok {
		if prior.identity != identity {
			return nil, true, fmt.Errorf("runner: script hook name %q collides with a different script identity", name)
		}
		return prior.audit, true, nil
	}
	scriptRegistrations.byName[name] = scriptRegistration{identity, audit}
	return audit, false, nil
}

func releaseScriptName(name string) {
	scriptRegistrations.Lock()
	delete(scriptRegistrations.byName, name)
	scriptRegistrations.Unlock()
}

// scriptHookHint explains an unregistered script-derived name: every script
// version has its own name, and the exact version must be (re)registered before
// the run, including older versions that still hold positions.
func scriptHookHint(name, marker string) string {
	if !strings.Contains(name, marker) {
		return ""
	}
	return " (script hook names embed the script version; activate that exact script version first, or use the name returned by registration)"
}

// markScriptParamsUsed stops the loader from flagging script params as typos.
func markScriptParamsUsed(p *Params, ref ScriptRef) {
	for k := range ref.Params {
		p.used[k] = true
	}
}

// RegisterScriptPairs registers `base` as a fixed-pairs strategy whose
// EntryFilter is the script, under the name base+"-js-"+identity12. Put that
// returned name in YAML `definition`. Another script version registers another
// name, so earlier positions and archives stay bound to the version that opened
// them. An existing spec.EntryFilter is ANDed before the script.
func RegisterScriptPairs(base string, ref ScriptRef, opts ScriptHookOptions, build func(*Params) (PairsSpec, error)) (string, *ScriptHookAudit, error) {
	return registerScriptPairs(base, ref, opts, build, RegisterPairs)
}

// RegisterScriptRollingPairs is RegisterScriptPairs for RegisterRollingPairs.
func RegisterScriptRollingPairs(base string, ref ScriptRef, opts ScriptHookOptions, build func(*Params) (RollingPairsSpec, error)) (string, *ScriptHookAudit, error) {
	return registerScriptPairs(base, ref, opts, build, RegisterRollingPairs)
}

type pairsSpecLike interface{ PairsSpec | RollingPairsSpec }

func registerScriptPairs[S pairsSpecLike](base string, ref ScriptRef, opts ScriptHookOptions, build func(*Params) (S, error), register func(string, func(*Params) (S, error)) error) (string, *ScriptHookAudit, error) {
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
	audit, existed, err := claimScriptName(name, identity, audit)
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
		releaseScriptName(name)
		return "", nil, err
	}
	return name, audit, nil
}

// ---------------------------------------------------------------- portfolio

// scriptPortfolioInput freezes one decision for the script. Values keep the
// factor Validity semantics: values[col][symbol] is a number only when the
// cell is valid, otherwise null, and validity[col][symbol] names the reason.
func scriptPortfolioInput(frame factor.Frame, universe factor.Universe, spec factor.PortfolioSpec, names map[int32]string) (map[string]any, error) {
	symbols := func(sids []int32, what string) ([]any, error) {
		out := make([]any, 0, len(sids))
		for _, sid := range sids {
			s := names[sid]
			if s == "" {
				return nil, fmt.Errorf("runner: script portfolio has no symbol for %s SID %d", what, sid)
			}
			out = append(out, s)
		}
		slices.SortFunc(out, func(a, b any) int { return strings.Compare(a.(string), b.(string)) })
		return out, nil
	}
	universeOut := map[string]any{"version": universe.Version, "static": universe.Static}
	for key, sids := range map[string][]int32{"investable": universe.Investable, "tradable": universe.Tradable, "reference": universe.Reference, "evaluation": universe.Evaluation, "tracked": universe.Tracked} {
		list, err := symbols(sids, key)
		if err != nil {
			return nil, err
		}
		universeOut[key] = list
	}
	columns := make([]string, 0, len(frame.Values))
	for col := range frame.Values {
		columns = append(columns, col)
	}
	slices.Sort(columns)
	values, validity := make(map[string]any, len(columns)), make(map[string]any, len(columns))
	for _, col := range columns {
		vs, ls := make(map[string]any, len(frame.Values[col])), make(map[string]any, len(frame.Values[col]))
		for sid, n := range frame.Values[col] {
			sym := names[sid]
			if sym == "" {
				continue // frame-only identity not part of the run's symbol map
			}
			vs[sym], ls[sym] = nil, n.Validity.String()
			if n.Validity == factor.Valid {
				vs[sym] = finiteOrNil(n.Value)
			}
		}
		values[col], validity[col] = vs, ls
	}
	return map[string]any{
		"decisionTime": spec.DecisionTime, "gridTime": frame.GridTime, "executableAt": spec.ExecutableAt, "expireAt": spec.ExpireAt,
		"mode": string(spec.Mode), "nav": spec.Budget.NAV, "currency": spec.Budget.Currency,
		"universe": universeOut, "columns": columns, "values": values, "validity": validity,
	}, nil
}

type scriptPortfolioOutput struct {
	Weights map[string]*float64 `json:"weights"`
}

// parseScriptWeights validates {weights:{symbol:number}} against the frozen
// universe and the declared exposure bounds.
func parseScriptWeights(raw any, universe factor.Universe, bySymbol map[string]int32, opts ScriptHookOptions, mode factor.PortfolioMode) (map[int32]float64, error) {
	enc, err := json.Marshal(raw)
	if err != nil {
		return nil, fmt.Errorf("script output is not finite JSON: %w", err)
	}
	var out scriptPortfolioOutput
	dec := json.NewDecoder(bytes.NewReader(enc))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&out); err != nil || out.Weights == nil {
		return nil, errors.New(`script output must be {weights:{"<symbol>": <number>}}`)
	}
	investable, tradable := map[int32]bool{}, map[int32]bool{}
	for _, sid := range universe.Investable {
		investable[sid] = true
	}
	for _, sid := range universe.Tradable {
		tradable[sid] = true
	}
	syms := make([]string, 0, len(out.Weights))
	for s := range out.Weights {
		syms = append(syms, s)
	}
	slices.Sort(syms) // deterministic error reporting and summation order
	targets := make(map[int32]float64, len(syms))
	gross := 0.0
	for _, s := range syms {
		w := out.Weights[s]
		sid, ok := bySymbol[s]
		switch {
		case w == nil || !utils.IsFinite(*w):
			return nil, fmt.Errorf("weight for %q must be a finite number", s)
		case !ok:
			return nil, fmt.Errorf("weight for unknown symbol %q (use symbols from ctx.universe.investable)", s)
		case !investable[sid] || !tradable[sid]:
			return nil, fmt.Errorf("symbol %q is not investable and tradable at this decision", s)
		case math.Abs(*w) > opts.maxWeight()+1e-12:
			return nil, fmt.Errorf("|weight| of %q is %g, above max_weight %g", s, *w, opts.maxWeight())
		}
		if *w == 0 && mode != factor.Patch {
			continue
		}
		targets[sid] = *w
		gross += math.Abs(*w)
	}
	if gross > opts.maxGross()+1e-9 {
		return nil, fmt.Errorf("gross exposure %g is above max_gross %g", gross, opts.maxGross())
	}
	return targets, nil
}

// RegisterScriptPortfolio registers a portfolio-slot script as the versioned
// PortfolioFactory "js-<name>-v<identity12>" and returns that name for YAML
// `portfolio.builder`. Builders are stateless and pure: each decision gets the
// frozen Frame/Universe and returns target weights. Any script error fails the
// decision (no silent fallback weights).
func RegisterScriptPortfolio(ref ScriptRef, opts ScriptHookOptions) (string, *ScriptHookAudit, error) {
	if err := ref.validate(ScriptSlotPortfolio); err != nil {
		return "", nil, err
	}
	if err := opts.validate(); err != nil {
		return "", nil, err
	}
	identity, err := ScriptHookIdentity(ref, opts)
	if err != nil {
		return "", nil, err
	}
	name := "js-" + ref.Name + "-v" + identity[:12]
	audit := newScriptAudit(ref)
	audit, existed, err := claimScriptName(name, identity, audit)
	if err != nil || existed {
		return name, audit, err
	}
	err = RegisterPortfolioFactory(name, func(c Config) (PortfolioBuilder, error) {
		names := maps.Clone(c.Snapshot.SIDMap)
		bySymbol := make(map[string]int32, len(names))
		for sid, s := range names {
			bySymbol[s] = sid
		}
		callOpts := opts
		if len(c.Manifest.Parameters) > 0 { // manifest params are already part of the strategy hash
			callOpts.Params = maps.Clone(opts.Params)
			if callOpts.Params == nil {
				callOpts.Params = map[string]any{}
			}
			for k, v := range c.Manifest.Parameters {
				if _, set := callOpts.Params[k]; !set {
					callOpts.Params[k] = finiteOrNil(v)
				}
			}
		}
		return func(frame factor.Frame, universe factor.Universe, spec factor.PortfolioSpec, _ research.PortfolioDefinition) (*factor.TargetPortfolio, []factor.Diagnostic, error) {
			fail := func(err error) (*factor.TargetPortfolio, []factor.Diagnostic, error) {
				audit.record(false, &ScriptHookEvent{spec.DecisionTime, name, "error", err.Error(), "fail"})
				return nil, nil, fmt.Errorf("runner: script portfolio %s: %w", name, err)
			}
			if frame.SnapshotID != spec.SnapshotID || frame.PlanHash != spec.FactorPlanHash || frame.DecisionTime != spec.DecisionTime || universe.Version != spec.UniverseVersion {
				return fail(errors.New("frame identity mismatch"))
			}
			input, err := scriptPortfolioInput(frame, universe, spec, names)
			if err != nil {
				return fail(err)
			}
			raw, err := callPure(ref, callOpts, identity, spec.DecisionTime, name, input)
			if err != nil {
				return fail(err)
			}
			targets, err := parseScriptWeights(raw, universe, bySymbol, opts, spec.Mode)
			if err != nil {
				return fail(err)
			}
			diag := []factor.Diagnostic{{Code: "script-portfolio-v1", Detail: fmt.Sprintf("script=%s hash=%s identity=%s", ref.Name, ref.Hash, identity)}}
			spec.Diagnostics = append(spec.Diagnostics, diag...)
			target, err := factor.NewTargetPortfolio(spec, targets)
			if err != nil {
				return fail(err)
			}
			audit.record(true, nil)
			return target, diag, nil
		}, nil
	}, func(c Config) error {
		for k := range opts.Params {
			if k == "" {
				return errors.New("runner: script portfolio params contain an empty name")
			}
		}
		return nil
	})
	if err != nil {
		releaseScriptName(name)
		return "", nil, err
	}
	return name, audit, nil
}
