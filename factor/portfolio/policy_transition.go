package fportfolio

import (
	"fmt"
	"math"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banbot/pkg/stats"
)

// Transition decides how a deselected held asset leaves the portfolio and how selected weights
// move toward the new ideal. It is registered by TransitionConfig.Mode.
type Transition interface {
	// Retire advances an asset that is held, deselected and past its minimum holding.
	// Its result is final for the asset this round: Retire writes r.targets/Allocations itself.
	Retire(r *lifeRound, sid int32, a *AssetLifecycle, e PositionEvidence) error
	// Blend adjusts the desired weights before the remainder allocation (rebalance rounds only).
	Blend(r *lifeRound) error
}

// transitions maps TransitionConfig.Mode to its implementation. The "cohort" mode is not a Transition:
// it replaces the whole lifeRound (see cohortProposers).
var transitions = registry.New[string, Transition]("factor.policy.transition")

type directTransition struct{}

// Retire flattens at once.
func (directTransition) Retire(r *lifeRound, sid int32, a *AssetLifecycle, _ PositionEvidence) error {
	a.Last = Allocation{AbsoluteQuantity, "0"}
	a.Exiting = true
	r.targets[sid] = a.Last
	return nil
}
func (directTransition) Blend(*lifeRound) error { return nil }

type targetStepTransition struct{}

// Retire leaves the asset to Blend, which interpolates the union of held and desired SIDs.
func (targetStepTransition) Retire(*lifeRound, int32, *AssetLifecycle, PositionEvidence) error {
	return nil
}

func (targetStepTransition) Blend(r *lifeRound) error {
	// Interpolate the union so new selections also enter from zero.
	for sid := range r.s.Assets {
		if _, selected := r.desired[sid]; !selected {
			r.desired[sid] = 0
		}
	}
	for _, sid := range mapSIDs(r.desired) {
		a := r.s.Assets[sid]
		if r.protected[sid] || r.hard[sid] || a != nil && a.Paused {
			delete(r.desired, sid)
			continue
		}
		previous := 0.0
		if a != nil {
			var err error
			previous, err = allocationWeight(a.Last, r.c, sid)
			if err != nil {
				return err
			}
		}
		r.desired[sid] = previous + r.p.config.Transition.Alpha*(r.desired[sid]-previous)
		if r.desired[sid] == 0 {
			r.targets[sid] = Allocation{NAVFraction, "0"}
		}
	}
	return nil
}

// steppedTransition exits over several rounds, along a linear or geometric schedule.
type steppedTransition struct{ linear bool }

func (steppedTransition) Blend(*lifeRound) error { return nil }

func (t steppedTransition) Retire(r *lifeRound, sid int32, a *AssetLifecycle, e PositionEvidence) error {
	c, cfgT := &r.c, r.p.config.Transition
	var err error
	if !a.Exiting {
		if cfgT.Basis == "quantity" && (e.IncreasingPending || e.PendingUnknown) {
			r.reasons = append(r.reasons, Diagnostic{"exit-await-reconcile", fmt.Sprintf("SID %d increasing intent must be reconciled before exit anchor", sid)})
			return nil
		}
		a.Exiting = true
		a.ExitStep = 0
		a.AnchorQuantity = e.Quantity
		if a.AnchorQuantity == "" {
			a.AnchorQuantity = "0"
		}
		a.AnchorWeight, err = allocationWeight(a.Last, *c, sid)
		if err != nil {
			return err
		}
	}
	a.ExitStep++
	steps := cfgT.ExitSteps
	if rule, ok := c.TransitionRules[sid]; ok && rule.ExitSteps > 0 {
		steps = rule.ExitSteps
	}
	if rule, ok := cfgT.ByAsset[c.AssetNames[sid]]; ok && rule.ExitSteps > 0 {
		steps = rule.ExitSteps
	}
	ratio := 0.0
	if t.linear {
		ratio = math.Max(0, 1-float64(a.ExitStep)/float64(steps))
	} else {
		rr := cfgT.Ratio
		if rule, ok := c.TransitionRules[sid]; ok && rule.Ratio > 0 {
			rr = rule.Ratio
		}
		if rule, ok := cfgT.ByAsset[c.AssetNames[sid]]; ok && rule.Ratio > 0 {
			rr = rule.Ratio
		}
		ratio = math.Pow(rr, float64(a.ExitStep))
		if ratio <= cfgT.FinalThreshold {
			ratio = 0
		}
	}
	if cfgT.Basis == "quantity" {
		quantity := "0"
		if ratio > 0 {
			if t.linear {
				quantity, err = ScaleQuantity(a.AnchorQuantity, max(0, steps-a.ExitStep), steps, e.Quantum)
			} else {
				quantity, err = ScaleQuantity(floatDecimal(mustQuantity(a.AnchorQuantity)*ratio), 1, 1, e.Quantum)
			}
			if err != nil {
				return err
			}
		}
		ceiling := e.Quantity
		if ceiling == "" {
			ceiling = "0"
		}
		ceilings := []string{ceiling}
		if a.Last.Basis == AbsoluteQuantity {
			ceilings = append(ceilings, a.Last.Value)
		}
		quantity, err = ClampQuantityMagnitude(quantity, ceilings...)
		if err != nil {
			return err
		}
		a.Last = Allocation{AbsoluteQuantity, quantity}
	} else {
		a.Last = Allocation{NAVFraction, floatDecimal(a.AnchorWeight * ratio)}
	}
	r.targets[sid] = a.Last
	return nil
}

func init() {
	transitions.MustRegister("direct", directTransition{})
	transitions.MustRegister("target-step", targetStepTransition{})
	transitions.MustRegister("linear-exit", steppedTransition{linear: true})
	transitions.MustRegister("geometric", steppedTransition{})
}

// transition resolves the round's Transition from the policy configuration.
func (r *lifeRound) transition() (Transition, error) {
	mode := r.p.config.Transition.Mode
	t, ok := transitions.Lookup(mode)
	if !ok {
		return nil, fmt.Errorf("factor: unknown transition %q", mode)
	}
	return t, nil
}

// applyHolding walks every lifecycle asset once and fixes its target for this round: forced exits
// (stop, risk, universe removal, maximum age), confirmed-risk clamps, reselection handling,
// minimum-holding protection and finally the Transition's retirement of deselected assets.
func (r *lifeRound) applyHolding() error {
	transition, err := r.transition()
	if err != nil {
		return err
	}
	for _, sid := range mapSIDs(r.s.Assets) {
		if err := r.holdAsset(transition, sid); err != nil {
			return err
		}
	}
	return nil
}

// holdAsset applies the holding rules to one tracked asset: forced exits, risk clamps, protection while a
// selection is not actionable, reselection of exiting assets and retirement of dropped ones.
func (r *lifeRound) holdAsset(transition Transition, sid int32) error {
	c, s, p := &r.c, r.s, r.p
	a := s.Assets[sid]
	e := c.Positions[sid]
	q, _ := positionQuantity(e)
	age := int64(0)
	if a.FirstFillTime > 0 {
		age = c.GridTime - a.FirstFillTime
	}
	h := p.holding(*c, sid)
	maximum := holdingMillis(h.MaxBars, h.MaxDuration, c.BarMillis)
	stopDiag, stopped := r.stopReasons[sid]
	forced := stopped || c.ForceExit[sid] != "" || !r.investable[sid] || maximum > 0 && a.FirstFillTime > 0 && age >= maximum
	if forced {
		r.forceExit(sid, a, stopped, stopDiag)
		return nil
	}
	if a.Forced && (q != 0 || e.PendingUnknown) {
		r.targets[sid] = Allocation{AbsoluteQuantity, "0"}
		delete(r.desired, sid)
		r.hard[sid] = true
		return nil
	}
	if (a.Exiting || a.Paused) && a.Last.Basis == AbsoluteQuantity {
		clamped, err := r.clampExitRisk(sid, a, e)
		if err != nil || clamped {
			return err
		}
	}
	point, scorePresent := c.Frame.Values[c.ScoreName][sid]
	missingHeldScore := c.Ideal == nil && (!scorePresent || point.Validity != fcore.Valid || !stats.IsFinite(point.Value))
	if !r.due || !r.selectionValid || missingHeldScore {
		r.protected[sid] = true
		return nil
	}
	want, selected := r.desired[sid]
	if selected && signed(want) != a.Direction && a.Direction != 0 {
		selected = false
		delete(r.desired, sid)
		r.reasons = append(r.reasons, Diagnostic{"reverse-await-flat", fmt.Sprintf("SID %d closes before reversing", sid)})
	}
	if selected && a.Exiting {
		var done bool
		if selected, done = r.reselectExiting(sid, a); done {
			return nil
		}
	}
	if selected && a.Paused {
		delete(r.desired, sid)
		r.targets[sid] = a.Last
		return nil
	}
	if !selected {
		a.Paused = false
	}
	if selected {
		return nil
	}
	minimum := holdingMillis(h.MinBars, h.MinDuration, c.BarMillis)
	if !a.Exiting && (minimum > 0 && a.FirstFillTime == 0 || age < minimum) {
		r.protected[sid] = true
		delete(r.desired, sid)
		return nil
	}
	return transition.Retire(r, sid, a, e)
}

// forceExit marks an asset as force-exited and targets a flat position, starting its cooldown once.
func (r *lifeRound) forceExit(sid int32, a *AssetLifecycle, stopped bool, stopDiag Diagnostic) {
	c := &r.c
	if !a.Forced {
		if r.p.config.Holding.CooldownBars > 0 {
			a.CooldownUntil = c.GridTime + int64(r.p.config.Holding.CooldownBars+1)*c.BarMillis
		} else {
			a.CooldownUntil = c.GridTime
		}
	}
	a.Forced = true
	a.Exiting = true
	a.Last = Allocation{AbsoluteQuantity, "0"}
	r.targets[sid] = a.Last
	delete(r.desired, sid)
	r.hard[sid] = true
	if stopped {
		r.reasons = append(r.reasons, stopDiag)
	} else {
		r.reasons = append(r.reasons, Diagnostic{"forced-exit", fmt.Sprintf("SID %d: risk, universe removal or maximum age", sid)})
	}
}

// clampExitRisk stops an exiting/paused absolute target from buying back past the confirmed position. It
// reports whether the target was clamped (the asset is then fully handled).
func (r *lifeRound) clampExitRisk(sid int32, a *AssetLifecycle, e PositionEvidence) (bool, error) {
	quantity := e.Quantity
	if quantity == "" {
		quantity = "0"
	}
	clamped, err := ClampQuantityMagnitude(a.Last.Value, quantity)
	if err != nil {
		return false, err
	}
	if clamped == a.Last.Value {
		return false, nil
	}
	a.Last.Value = clamped
	r.targets[sid] = a.Last
	r.hard[sid] = true
	delete(r.desired, sid)
	r.reasons = append(r.reasons, Diagnostic{"exit-risk-clamp", fmt.Sprintf("SID %d confirmed risk reduction cannot be bought back", sid)})
	return true, nil
}

// reselectExiting applies the configured OnReselect behavior to an exiting asset that was selected again.
// It returns the updated selected flag and whether the asset is fully handled.
func (r *lifeRound) reselectExiting(sid int32, a *AssetLifecycle) (selected, done bool) {
	selected = true
	switch r.p.config.Transition.OnReselect {
	case "restore":
		a.Exiting = false
		a.Paused = false
		a.ExitStep = 0
		a.AnchorQuantity = ""
	case "resume":
		a.Exiting = false
		a.Paused = true
		delete(r.desired, sid)
		r.targets[sid] = a.Last
		return selected, true
	case "finish", "new-cohort":
		selected = false
		delete(r.desired, sid)
	}
	return selected, false
}
