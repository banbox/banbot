package runner

import (
	"encoding/json"
	"fmt"
	"github.com/banbox/banbot/internal/defs"
	"slices"

	"github.com/banbox/banbot/pkg/stats"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/factor/expr"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/factor/screen"
	"github.com/banbox/banexg/utils"
)

// decisionEngine owns the shared CS definition and incremental computation.
// Drivers retain observation, publication, clocks, research maturity and sinks:
// replay evaluates frozen snapshots directly; live commits through RoundBarrier.
type decisionEngine struct {
	plan                  *fcore.Plan
	combo                 research.ComboSpec
	manifest              *research.Manifest
	session               *fcore.Session
	strategyID, accountID string
	currency              string
	portfolio             research.PortfolioDefinition
	builder               PortfolioBuilder
	shared                *sharedComputation
	screen                *screen.Definition
}

func defaultComboColumns(outputs []string, extraReserved ...string) []string {
	cols := make([]string, 0, len(outputs))
	for _, name := range outputs {
		if !fportfolio.IsReservedOutput(name) && !slices.Contains(extraReserved, name) {
			cols = append(cols, name)
		}
	}
	return cols
}

func allocationReservedColumns(c Config) []string {
	a := c.Manifest.Portfolio.Allocation
	if a == nil {
		return nil
	}
	var cols []string
	if a.VolatilityColumn != "" {
		cols = append(cols, a.VolatilityColumn)
	}
	if a.BetaColumn != "" {
		cols = append(cols, a.BetaColumn)
	}
	return cols
}

func compileDecision(c Config) (*fcore.Plan, research.ComboSpec, error) {
	var plan *fcore.Plan
	var combo research.ComboSpec
	var err error
	if c.Expressions != nil {
		if c.Plan != nil || c.Definition != "" {
			return nil, combo, fmt.Errorf("runner: expressions, plan and explicit definition are mutually exclusive")
		}
		spec, screenColumns, serr := screenedExpressions(c)
		if serr != nil {
			return nil, combo, serr
		}
		plan, err = expr.Compile(spec)
		if err != nil {
			return nil, combo, err
		}
		combo = c.Expressions.Combine
		if combo.Method == "" {
			combo.Method = research.Equal
		}
		if len(combo.Columns) == 0 {
			combo.Columns = defaultComboColumns(plan.Outputs(), append(allocationReservedColumns(c), screenColumns...)...)
		}
	} else if c.Plan != nil {
		plan = c.Plan
	} else {
		builder, ok := c.registry().definitionBuilder(c.Definition)
		if !ok {
			return nil, combo, fmt.Errorf("%w %q%s", defs.ErrUnregisteredDefinition, c.Definition, scriptHookHint(c.Definition, "-js-"))
		}
		plan, combo, err = builder(c)
		if err != nil {
			return nil, combo, err
		}
	}
	if c.Screen != nil && c.Expressions == nil {
		return nil, combo, fmt.Errorf("runner: screen requires expressions")
	}
	if c.Combo.Method != "" {
		combo = c.Combo
	}
	if plan == nil || combo.Method == "" {
		return nil, combo, fmt.Errorf("runner: definition requires plan and combiner")
	}
	if research.IsHistoryMethod(combo.Method) && combo.Label == "" && len(c.Manifest.Labels) > 1 {
		primary := c.Manifest.Labels[0]
		for _, label := range c.Manifest.Labels[1:] {
			if label.Horizon < primary.Horizon || label.Horizon == primary.Horizon && label.Name < primary.Name {
				primary = label
			}
		}
		combo.Label = primary.Name
	}
	if research.IsHistoryMethod(combo.Method) && combo.Label != "" {
		found := false
		for _, label := range c.Manifest.Labels {
			if label.Name == combo.Label {
				found = true
				break
			}
		}
		if !found {
			return nil, combo, fmt.Errorf("runner: history label not declared")
		}
	}
	if c.Expressions != nil {
		if c.DecisionInterval > 0 {
			// The runner advances one decision grid; bindings cannot change its cadence.
			seconds, timeframeErr := utils.TFToSecSafe(plan.TimeFrame())
			if timeframeErr != nil || int64(seconds)*1000 != c.DecisionInterval {
				return nil, combo, fmt.Errorf("runner: expression timeframe must match decision interval")
			}
		}
		if err := validateExpressionCombo(plan, combo); err != nil {
			return nil, combo, err
		}
	}
	if err := research.ValidateComboSpec(combo); err != nil {
		return nil, combo, err
	}
	return plan, combo, nil
}

// screenedExpressions is the expression spec of the policy plus the output columns of its screen funnel (the
// original spec when there is none), with the names of the added columns.
func screenedExpressions(c Config) (expr.Spec, []string, error) {
	if c.Screen == nil {
		return *c.Expressions, nil, nil
	}
	if err := c.Screen.Validate(); err != nil {
		return expr.Spec{}, nil, err
	}
	spec := expr.CloneSpec(*c.Expressions)
	if spec.Outputs == nil {
		spec.Outputs = map[string]string{}
	}
	for column, source := range c.Screen.Outputs() {
		if _, taken := spec.Outputs[column]; taken {
			return expr.Spec{}, nil, fmt.Errorf("runner: expressions output %q is reserved for the screen funnel", column)
		}
		spec.Outputs[column] = source
	}
	return spec, c.Screen.Columns(), nil
}

func validateExpressionCombo(plan *fcore.Plan, combo research.ComboSpec) error {
	if combo.Method != research.Equal && combo.Method != research.Fixed && !research.IsHistoryMethod(combo.Method) {
		return fmt.Errorf("runner: unsupported expression combine method %q", combo.Method)
	}
	if len(combo.Columns) == 0 {
		return fmt.Errorf("runner: expression combine requires columns")
	}
	outputs := plan.Outputs()
	seen := map[string]bool{}
	for _, name := range combo.Columns {
		if !slices.Contains(outputs, name) || seen[name] {
			return fmt.Errorf("runner: unknown or repeated expression combine column %q", name)
		}
		seen[name] = true
		if combo.Method == research.Fixed {
			weight, ok := combo.Weights[name]
			if !ok || !stats.IsFinite(weight) {
				return fmt.Errorf("runner: fixed expression weight missing/nonfinite for %q", name)
			}
		}
	}
	for name := range combo.Weights {
		if !seen[name] {
			return fmt.Errorf("runner: expression weight references unknown combination column %q", name)
		}
	}
	return nil
}

// decisionManifestSpec derives definition fields consistently for preflight and
// drivers. Execution assumptions and observed input lineage belong to drivers.
func decisionManifestSpec(c Config, plan *fcore.Plan, combo research.ComboSpec) research.ManifestSpec {
	spec := c.Manifest
	spec.Combo = combo
	spec.FactorPlanHash = plan.Hash()
	spec.UniverseVersion = c.Snapshot.Universe.Version
	spec.VisibilityPolicy = c.Snapshot.VisibilityPolicy
	spec.StaticUniverse = c.Snapshot.Universe.Static && !c.EffectiveRollingUniverse().Enabled()
	return spec
}

// Run-specific lineage and latency assumptions are supplied by each driver.
func newDecisionEngine(c Config, plan *fcore.Plan, combo research.ComboSpec) (*decisionEngine, error) {
	var err error
	c, err = PreparePortfolioConfig(c)
	if err != nil {
		return nil, err
	}
	c.Manifest = decisionManifestSpec(c, plan, combo)
	manifest, err := research.BuildManifest(c.Manifest)
	if err != nil {
		return nil, err
	}
	definition := manifest.Spec()
	engine := &decisionEngine{screen: c.Screen, plan: plan, combo: definition.Combo, manifest: manifest, strategyID: c.StrategyID, accountID: c.AccountID, currency: definition.Currency, portfolio: definition.Portfolio, builder: c.PortfolioBuilder}
	if c.ComputationGroup != nil {
		engine.shared, err = c.ComputationGroup.acquire(c, plan)
		if err != nil {
			return nil, err
		}
		engine.session = engine.shared.session
	} else {
		engine.session, err = fcore.NewSession(plan)
		if err != nil {
			return nil, err
		}
		engine.session.SetSideInputs(c.sideInputs())
	}
	return engine, nil
}

// combine accepts only already matured, visible IC history. Labels themselves
// never enter inference; the archival driver owns their maturity queue.
func (e *decisionEngine) combine(frame fcore.Frame, universe fcore.Universe, history *research.ICHistory) (fcore.Frame, []fportfolio.Diagnostic, error) {
	score, diagnostics, err := research.Combine(frame, universe, e.combo, history)
	if err != nil {
		return fcore.Frame{}, nil, err
	}
	frame.Values["score"] = score
	return frame, diagnostics, nil
}

func (e *decisionEngine) portfolioSpec(frame fcore.Frame, universe fcore.Universe, sequence uint64, nav float64, executableAt, expireAt int64) fportfolio.PortfolioSpec {
	return fportfolio.PortfolioSpec{
		StrategyID: e.strategyID, AccountID: e.accountID,
		DecisionTime: frame.DecisionTime, ExecutableAt: executableAt, ExpireAt: expireAt,
		PlanSequence: sequence, SnapshotID: frame.SnapshotID,
		PlanHash: e.manifest.StrategyHash(), FactorPlanHash: e.plan.Hash(), UniverseVersion: universe.Version,
		Budget: fportfolio.FrozenBudget{Version: fmt.Sprint(sequence), Currency: e.currency, NAV: nav}, Mode: e.portfolio.Mode,
	}
}

// buildPortfolio builds the ideal portfolio of one decision. With a screen funnel the Investable and Tradable pools
// are first narrowed to the instruments the funnel keeps, and the funnel report rides on the diagnostics.
func (e *decisionEngine) buildPortfolio(frame fcore.Frame, universe fcore.Universe, sequence uint64, nav float64, executableAt, expireAt int64) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error) {
	if e.screen == nil {
		return e.buildPortfolioOn(frame, universe, sequence, nav, executableAt, expireAt)
	}
	universe, diag, err := e.applyScreen(frame, universe)
	if err != nil {
		return nil, nil, err
	}
	p, diags, err := e.buildPortfolioOn(frame, universe, sequence, nav, executableAt, expireAt)
	return p, append(diags, diag), err
}

// applyScreen runs the funnel over the instruments that are both Investable and Tradable.
func (e *decisionEngine) applyScreen(frame fcore.Frame, universe fcore.Universe) (fcore.Universe, fportfolio.Diagnostic, error) {
	candidates := make([]int32, 0, len(universe.Investable))
	tradable := make(map[int32]bool, len(universe.Tradable))
	for _, sid := range universe.Tradable {
		tradable[sid] = true
	}
	for _, sid := range universe.Investable {
		if tradable[sid] {
			candidates = append(candidates, sid)
		}
	}
	report := screen.Apply(*e.screen, frame, candidates)
	kept := make(map[int32]bool, len(report.Selected))
	for _, sid := range report.Selected {
		kept[sid] = true
	}
	narrow := func(pool []int32) []int32 {
		out := make([]int32, 0, len(pool))
		for _, sid := range pool {
			if kept[sid] {
				out = append(out, sid)
			}
		}
		return out
	}
	universe = fcore.CloneUniverse(universe)
	universe.Investable, universe.Tradable = narrow(universe.Investable), narrow(universe.Tradable)
	detail, err := json.Marshal(report)
	if err != nil {
		return universe, fportfolio.Diagnostic{}, err
	}
	return universe, fportfolio.Diagnostic{Code: screen.DiagnosticCode, Detail: string(detail)}, nil
}

func (e *decisionEngine) buildPortfolioOn(frame fcore.Frame, universe fcore.Universe, sequence uint64, nav float64, executableAt, expireAt int64) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error) {
	spec := e.portfolioSpec(frame, universe, sequence, nav, executableAt, expireAt)
	longScale, shortScale, scaled := fportfolio.ExposureScales(frame, universe)
	if e.builder != nil {
		p, diags, err := e.builder(fcore.CloneFrame(frame), fcore.CloneUniverse(universe), spec, e.portfolio)
		if err != nil || p == nil || !scaled {
			return p, diags, err
		}
		raw := p.Targets()
		scaledWeights := make(map[int32]float64, len(raw))
		pspec := p.Spec()
		for sid, w := range raw {
			if w > 0 {
				w *= longScale
			} else if w < 0 {
				w *= shortScale
			}
			if w == 0 && pspec.Mode != fportfolio.Patch {
				continue
			}
			scaledWeights[sid] = w
		}
		out, err := fportfolio.NewTargetPortfolio(pspec, scaledWeights)
		return out, diags, err
	}
	if ep := e.portfolio.EffectivePolicy(); ep != "" && e.portfolio.Builder == "" {
		if ep != "lifecycle-v1" {
			// A complete custom policy owns selection and allocation itself.
			return nil, nil, nil
		}
		config, err := e.portfolio.PolicyConfig()
		if err != nil {
			return nil, nil, err
		}
		if scaled {
			config.LongNotional *= longScale
			config.ShortNotional *= shortScale
		}
		return fportfolio.SelectPortfolio(frame, universe, spec, config)
	}
	gate := fportfolio.ScoreGate{
		LongMinScore:       e.portfolio.LongMinScore,
		ShortMaxScore:      e.portfolio.ShortMaxScore,
		UnfilledSlotPolicy: e.portfolio.UnfilledSlotPolicy,
		AssetCap:           e.portfolio.AssetCap,
	}
	return fportfolio.TopBottomKDynamic(frame, "score", universe, spec, e.portfolio.K, e.portfolio.LongNotional*longScale, e.portfolio.ShortNotional*shortScale, gate, scaled)
}
