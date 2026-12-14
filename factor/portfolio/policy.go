package fportfolio

import (
	"encoding/json"
	"errors"

	fstore "github.com/banbox/banbot/factor/store"
)

// LifecyclePolicy is the "lifecycle-v1" PortfolioPolicy. Propose only orchestrates the stages of
// one decision round; every stage lives in its own file and is assembled by name from a registry:
//
//	Selector    policy_selector.go    "score" | "ideal"          -> desired weights
//	Allocator   policy_allocator.go   AllocationConfig.Method     -> per-side sizing (pkg/stats/risk solvers)
//	Stops       policy_stops.go       stop-loss, trailing-stop    -> forced exits
//	Transition  policy_transition.go  TransitionConfig.Mode       -> how deselected assets leave
//	Constraints policy_constraints.go registered, ordered limits  -> final scaling
//	Cohort      policy_cohort.go      Mode "cohort"              -> replaces the lifeRound with staggered batches
type LifecyclePolicy struct {
	config PortfolioPolicyConfig
	hash   string
}

func NewLifecyclePolicy(config PortfolioPolicyConfig) (PortfolioPolicy, error) {
	c, err := NormalizePortfolioPolicyConfig(config)
	if err != nil {
		return nil, err
	}
	if c.Policy != "lifecycle-v1" {
		return nil, errors.New("factor: lifecycle factory requires lifecycle-v1")
	}
	hash, err := fstore.ContentHash(c)
	return &LifecyclePolicy{c, hash}, err
}

func (p *LifecyclePolicy) Config() PortfolioPolicyConfig { return ClonePortfolioPolicyConfig(p.config) }

func (p *LifecyclePolicy) effectiveConfig(c PortfolioContext) PortfolioPolicyConfig {
	cfg := ClonePortfolioPolicyConfig(p.config)
	if !c.RiskOnly {
		longScale, shortScale, active := ExposureScales(c.Frame, c.Universe)
		if active {
			cfg.LongNotional *= longScale
			cfg.ShortNotional *= shortScale
		}
	}
	return cfg
}

// lifeRound is the working set of one Propose call shared by the pipeline stages.
type lifeRound struct {
	p        *LifecyclePolicy
	c        PortfolioContext
	s        LifecycleState
	cfg      PortfolioPolicyConfig
	due      bool
	schedule int64

	stopReasons map[int32]Diagnostic
	cooldown    map[int32]bool
	investable  map[int32]bool

	selectionValid bool
	desired        map[int32]float64
	scores         map[int32]float64
	targets        map[int32]Allocation
	hard           map[int32]bool
	protected      map[int32]bool
	reasons        []Diagnostic
}

func (p *LifecyclePolicy) Propose(c PortfolioContext, raw json.RawMessage) (PortfolioProposal, error) {
	if err := p.normalizeContext(&c); err != nil {
		return PortfolioProposal{}, err
	}
	s, duplicate, err := p.openState(&c, raw)
	if err != nil || duplicate != nil {
		if duplicate != nil {
			return *duplicate, err
		}
		return PortfolioProposal{}, err
	}
	r := &lifeRound{p: p, c: c, s: s}
	if err := r.syncLifecycle(); err != nil {
		return PortfolioProposal{}, err
	}
	r.evaluateStops()
	if cohort, ok := cohortProposers.Lookup(p.config.Transition.Mode); ok {
		return cohort.Propose(p, r.c, r.s, r.due, r.schedule)
	}
	return r.proposeLifecycle()
}

// proposeLifecycle runs Selector -> Allocator -> Transition/Stops -> Constraints for one round.
func (r *lifeRound) proposeLifecycle() (PortfolioProposal, error) {
	c, s := &r.c, r.s
	r.cfg = r.p.effectiveConfig(*c)
	var err error
	var diags []Diagnostic
	r.desired, r.selectionValid, diags, err = r.selectIdeal()
	if err != nil {
		return PortfolioProposal{}, err
	}
	r.reasons = append(r.reasons, diags...)
	if r.selectionValid {
		if err := r.allocateDesired(); err != nil {
			return PortfolioProposal{}, err
		}
	}
	r.targets = make(map[int32]Allocation, len(s.Assets))
	for sid, a := range s.Assets {
		r.targets[sid] = a.Last
	}
	r.hard, r.protected = map[int32]bool{}, map[int32]bool{}
	if err := r.applyHolding(); err != nil {
		return PortfolioProposal{}, err
	}
	rebalance := r.due && r.selectionValid
	emit := len(r.hard) > 0 || rebalance
	if rebalance {
		transition, err := r.transition()
		if err != nil {
			return PortfolioProposal{}, err
		}
		if err := transition.Blend(r); err != nil {
			return PortfolioProposal{}, err
		}
		r.p.allocateRemainder(*c, s, r.desired, r.targets, r.hard, &r.reasons, r.cfg)
		s.LastRound = r.schedule
		s.HasRound = true
	}
	offScheduleHardOnly := !rebalance && len(r.hard) > 0
	if c.RiskOnly || offScheduleHardOnly {
		riskTargets := map[int32]Allocation{}
		for sid := range r.hard {
			riskTargets[sid] = r.targets[sid]
		}
		r.targets = riskTargets
	}
	if emit {
		if err := r.runConstraints(r.cfg, r.targets, r.hard); err != nil {
			return PortfolioProposal{}, err
		}
		if rebalance {
			r.p.applyDriftThreshold(*c, r.targets, r.hard, &r.reasons, r.cfg)
		}
		r.recordTargets()
	}
	return r.p.finish(*c, s, r.targets, r.reasons, emit, offScheduleHardOnly)
}
