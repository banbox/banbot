package fportfolio

import (
	"fmt"
	"math"
	"slices"

	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/pkg/stats"
)

func (p *LifecyclePolicy) allocateRemainder(c PortfolioContext, s LifecycleState, desired map[int32]float64, targets map[int32]Allocation, hard map[int32]bool, reasons *[]Diagnostic, cfg PortfolioPolicyConfig) {
	for _, side := range []int{1, -1} {
		budget := cfg.LongNotional
		if side < 0 {
			budget = cfg.ShortNotional
		}
		budget *= 1 - cfg.Allocation.ReserveRatio
		tail := 0.0
		for _, sid := range mapSIDs(targets) {
			if _, selected := desired[sid]; selected {
				continue
			}
			w, e := allocationWeight(targets[sid], c, sid)
			if e == nil && signed(w) == side {
				tail += math.Abs(w)
			}
		}
		available := math.Max(0, budget-tail)
		total := 0.0
		for _, sid := range mapSIDs(desired) {
			if signed(desired[sid]) == side && !hard[sid] && !(s.Assets[sid] != nil && c.GridTime < s.Assets[sid].CooldownUntil) {
				total += math.Abs(desired[sid])
			}
		}
		scale := 1.0
		if total > available && total > 0 {
			scale = available / total
			*reasons = append(*reasons, Diagnostic{"tail-budget", fmt.Sprintf("side %d tail %.6g leaves %.6g NAV fraction", side, tail, available)})
		}
		for _, sid := range mapSIDs(desired) {
			w := desired[sid]
			if signed(w) != side || hard[sid] {
				continue
			}
			if a := s.Assets[sid]; a != nil && c.GridTime < a.CooldownUntil {
				targets[sid] = Allocation{AbsoluteQuantity, "0"}
				continue
			}
			targets[sid] = Allocation{NAVFraction, floatDecimal(w * scale)}
		}
	}
}

// ConstraintState is the working set every Constraint scales: the round's targets with their
// NAV-fraction weights kept in sync. Constraints mutate it only through Scale.
type ConstraintState struct {
	Round   *lifeRound
	Config  PortfolioPolicyConfig
	Targets map[int32]Allocation
	Hard    map[int32]bool
	Weights map[int32]float64
	Reasons *[]Diagnostic
	sids    []int32
}

// Constraint is one portfolio-level limit applied to the round's targets.
type Constraint interface {
	Apply(st *ConstraintState) error
}

type constraintFunc func(st *ConstraintState) error

func (f constraintFunc) Apply(st *ConstraintState) error { return f(st) }

// constraints holds the named constraints; they run in registration order.
var constraints = registry.New[string, Constraint]("factor.policy.constraint")

// Scale multiplies the listed SIDs by scale (<1) and records the reason.
func (st *ConstraintState) Scale(sids []int32, scale float64, reason string) error {
	if scale >= 1 {
		return nil
	}
	c := st.Round.c
	for _, sid := range sids {
		a := st.Targets[sid]
		if a.Basis == NAVFraction {
			a.Value = floatDecimal(st.Weights[sid] * scale)
		} else {
			q, err := ScaleQuantity(floatDecimal(mustQuantity(a.Value)*scale), 1, 1, c.Positions[sid].Quantum)
			if err != nil {
				return err
			}
			a.Value = q
		}
		st.Targets[sid] = a
		st.Weights[sid] *= scale
	}
	*st.Reasons = append(*st.Reasons, Diagnostic{"constraint-scale", reason})
	return nil
}

// runConstraints applies every registered constraint, in order, to targets.
func (r *lifeRound) runConstraints(cfg PortfolioPolicyConfig, targets map[int32]Allocation, hard map[int32]bool) error {
	st := &ConstraintState{Round: r, Config: cfg, Targets: targets, Hard: hard, Weights: make(map[int32]float64, len(targets)), Reasons: &r.reasons}
	for _, name := range constraints.Keys() {
		if err := constraints.Get(name).Apply(st); err != nil {
			return err
		}
	}
	return nil
}

func (st *ConstraintState) sortedSIDs() []int32 { return mapSIDs(st.Weights) }

func init() {
	// visible-inputs resolves each target's weight and checks the inputs later constraints need.
	constraints.MustRegister("visible-inputs", constraintFunc(func(st *ConstraintState) error {
		c, cfg := &st.Round.c, st.Config
		for _, sid := range mapSIDs(st.Targets) {
			w, err := allocationWeight(st.Targets[sid], *c, sid)
			if err != nil {
				return err
			}
			st.Weights[sid] = w
			if w != 0 && len(cfg.Allocation.GroupCaps) > 0 {
				if _, ok := c.Groups[sid]; !ok {
					return fmt.Errorf("factor: group caps require visible group for SID %d", sid)
				}
			}
			if w != 0 && cfg.Allocation.BetaCap > 0 {
				beta, ok := c.Beta[sid]
				if !ok || !stats.IsFinite(beta) {
					return fmt.Errorf("factor: beta cap requires visible finite beta for SID %d", sid)
				}
			}
		}
		return nil
	}))
	constraints.MustRegister("asset-cap", constraintFunc(func(st *ConstraintState) error {
		cap := st.Config.Allocation.AssetCap
		if cap <= 0 {
			return nil
		}
		for _, sid := range st.sortedSIDs() {
			if math.Abs(st.Weights[sid]) > cap {
				if err := st.Scale([]int32{sid}, cap/math.Abs(st.Weights[sid]), fmt.Sprintf("SID %d asset cap", sid)); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	constraints.MustRegister("side-budget", constraintFunc(func(st *ConstraintState) error {
		cfg := st.Config
		for _, side := range []int{1, -1} {
			limit := cfg.LongNotional
			if side < 0 {
				limit = cfg.ShortNotional
			}
			limit *= 1 - cfg.Allocation.ReserveRatio
			total := 0.0
			var ids []int32
			for _, sid := range st.sortedSIDs() {
				if signed(st.Weights[sid]) == side {
					ids = append(ids, sid)
					total += math.Abs(st.Weights[sid])
				}
			}
			if total > limit {
				if err := st.Scale(ids, limit/total, "side budget includes protected and exit quantities"); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	constraints.MustRegister("group-cap", constraintFunc(func(st *ConstraintState) error {
		caps := st.Config.Allocation.GroupCaps
		groupNames := make([]string, 0, len(caps))
		for group := range caps {
			groupNames = append(groupNames, group)
		}
		slices.Sort(groupNames)
		for _, group := range groupNames {
			cap := caps[group]
			total := 0.0
			var ids []int32
			for _, sid := range st.sortedSIDs() {
				if st.Round.c.Groups[sid] == group {
					ids = append(ids, sid)
					total += math.Abs(st.Weights[sid])
				}
			}
			if total > cap {
				if err := st.Scale(ids, cap/total, "group cap "+group); err != nil {
					return err
				}
			}
		}
		return nil
	}))
	constraints.MustRegister("net-beta-cap", constraintFunc(func(st *ConstraintState) error {
		c, cfg := &st.Round.c, st.Config
		net, beta := 0.0, 0.0
		for _, sid := range st.sortedSIDs() {
			net += st.Weights[sid]
			beta += st.Weights[sid] * c.Beta[sid]
		}
		scale := 1.0
		if cfg.Allocation.NetCap > 0 && math.Abs(net) > cfg.Allocation.NetCap {
			scale = math.Min(scale, cfg.Allocation.NetCap/math.Abs(net))
		}
		if cfg.Allocation.BetaCap > 0 && math.Abs(beta) > cfg.Allocation.BetaCap {
			scale = math.Min(scale, cfg.Allocation.BetaCap/math.Abs(beta))
		}
		return st.Scale(st.sortedSIDs(), scale, "net/beta cap")
	}))
	constraints.MustRegister("capital-limit", constraintFunc(func(st *ConstraintState) error {
		c := &st.Round.c
		if c.CapitalLimit <= 0 {
			return nil
		}
		gross := 0.0
		for _, sid := range st.sortedSIDs() {
			gross += math.Abs(st.Weights[sid])
		}
		limit := c.CapitalLimit / c.Spec.Budget.NAV
		if gross > limit {
			return st.Scale(st.sortedSIDs(), limit/gross, "strategy capital limit")
		}
		return nil
	}))
	constraints.MustRegister("turnover", constraintFunc(applyTurnoverLimit))
}

// applyTurnoverLimit scales ordinary (non-hard) moves toward the previous weights, then re-checks
// the risk caps that interpolation may have revived; the caps take precedence on conflict.
func applyTurnoverLimit(st *ConstraintState) error {
	r := st.Round
	c, cfg, targets, hard := r.c, st.Config, st.Targets, st.Hard
	limit := cfg.Allocation.TurnoverLimit
	if limit <= 0 {
		return nil
	}
	previous := map[int32]float64{}
	previousAllocations := c.previousAllocations
	if c.Previous != nil {
		previousAllocations = c.Previous.Allocations()
	}
	for _, sid := range mapSIDs(previousAllocations) {
		w, err := allocationWeight(previousAllocations[sid], c, sid)
		if err != nil {
			return err
		}
		previous[sid] = w
	}
	weights := st.Weights
	turnover := 0.0
	for _, sid := range st.sortedSIDs() {
		if !hard[sid] {
			turnover += .5 * math.Abs(weights[sid]-previous[sid])
		}
	}
	if turnover <= limit {
		return nil
	}
	ratio := limit / turnover
	for _, sid := range st.sortedSIDs() {
		if hard[sid] {
			continue
		}
		next := previous[sid] + ratio*(weights[sid]-previous[sid])
		a := targets[sid]
		if a.Basis == NAVFraction {
			a.Value = floatDecimal(next)
		} else {
			mark := c.Marks[sid]
			q, err := ScaleQuantity(floatDecimal(next*c.Spec.Budget.NAV/mark), 1, 1, c.Positions[sid].Quantum)
			if err != nil {
				return err
			}
			if life := r.s.Assets[sid]; life != nil && life.Exiting {
				quantity := c.Positions[sid].Quantity
				if quantity == "" {
					quantity = "0"
				}
				q, err = ClampQuantityMagnitude(q, quantity)
				if err != nil {
					return err
				}
			}
			a.Value = q
		}
		targets[sid] = a
	}
	*st.Reasons = append(*st.Reasons, Diagnostic{"turnover-limited", "ordinary estimated half-L1 turnover scaled; hard exits exempt"})
	// Turnover interpolation can revive a previously over-budget position.
	// Recheck risk limits after smoothing, with explicit conflict reporting.
	before := len(*st.Reasons)
	riskCfg := ClonePortfolioPolicyConfig(cfg)
	riskCfg.Allocation.TurnoverLimit = 0
	if err := r.runConstraints(riskCfg, targets, hard); err != nil {
		return err
	}
	if len(*st.Reasons) > before {
		*st.Reasons = append(*st.Reasons, Diagnostic{"constraint-infeasible", "turnover preference conflicts with risk caps; risk caps take precedence"})
	}
	return nil
}

func (p *LifecyclePolicy) applyDriftThreshold(c PortfolioContext, targets map[int32]Allocation, hard map[int32]bool, reasons *[]Diagnostic, cfg PortfolioPolicyConfig) {
	drift := cfg.EffectiveDriftThreshold()
	if drift <= 0 || c.Spec.Budget.NAV <= 0 {
		return
	}
	for _, sid := range mapSIDs(targets) {
		if hard[sid] {
			continue
		}
		a := targets[sid]
		if a.Basis != NAVFraction || a.Value == "0" {
			continue
		}
		wTarget, err := decimalFloat(a.Value)
		if err != nil || wTarget == 0 {
			continue
		}
		e := c.Positions[sid]
		curQty, qErr := positionQuantity(e)
		pendingQty, pErr := pendingQuantity(e)
		mark := c.Marks[sid]
		if qErr != nil || pErr != nil || curQty == 0 || pendingQty != 0 || e.PendingUnknown || e.IncreasingPending || mark <= 0 {
			continue
		}
		wCur := curQty * mark / c.Spec.Budget.NAV
		if wCur*wTarget > 0 && math.Abs(wTarget-wCur) < drift {
			canonQty, cErr := CanonicalDecimal(e.Quantity)
			if cErr == nil && canonQty != "0" {
				targets[sid] = Allocation{AbsoluteQuantity, canonQty}
				*reasons = append(*reasons, Diagnostic{"drift-buffer", fmt.Sprintf("SID %d |%.6g - %.6g| < %.6g preserves held units", sid, wTarget, wCur, drift)})
			}
		}
	}
}
