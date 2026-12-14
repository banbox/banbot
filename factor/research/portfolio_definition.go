package research

import (
	"encoding/json"
	"errors"

	finputs "github.com/banbox/banbot/factor/inputs"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/internal/defs"
	"github.com/banbox/banbot/pkg/stats"
)

// ClonePortfolioDefinition preserves legacy JSON identity when policy is absent.
func ClonePortfolioDefinition(d PortfolioDefinition) PortfolioDefinition {
	d.PolicyParams = append(json.RawMessage(nil), d.PolicyParams...)
	if d.LongMinScore != nil {
		v := *d.LongMinScore
		d.LongMinScore = &v
	}
	if d.ShortMaxScore != nil {
		v := *d.ShortMaxScore
		d.ShortMaxScore = &v
	}
	if d.Rebalance != nil {
		value := *d.Rebalance
		d.Rebalance = &value
	}
	if d.Selection != nil {
		value := fportfolio.ClonePortfolioPolicyConfig(fportfolio.PortfolioPolicyConfig{Selection: *d.Selection}).Selection
		d.Selection = &value
	}
	if d.Holding != nil {
		value := fportfolio.ClonePortfolioPolicyConfig(fportfolio.PortfolioPolicyConfig{Holding: *d.Holding}).Holding
		d.Holding = &value
	}
	if d.Transition != nil {
		value := fportfolio.ClonePortfolioPolicyConfig(fportfolio.PortfolioPolicyConfig{Transition: *d.Transition}).Transition
		d.Transition = &value
	}
	if d.Allocation != nil {
		value := fportfolio.ClonePortfolioPolicyConfig(fportfolio.PortfolioPolicyConfig{Allocation: *d.Allocation}).Allocation
		d.Allocation = &value
	}
	d.Universe = finputs.CloneRollingUniverseConfig(d.Universe)
	return d
}

// EffectivePolicy returns the explicit policy name, or promotes to "lifecycle-v1"
// when lifecycle/allocation sub-blocks are configured without custom policy_params.
func (d PortfolioDefinition) EffectivePolicy() string {
	if d.Policy != "" {
		return d.Policy
	}
	if d.PolicyParams == nil && (d.Rebalance != nil || d.Selection != nil || d.Holding != nil || d.Transition != nil || d.Allocation != nil) {
		return "lifecycle-v1"
	}
	return ""
}

func (d PortfolioDefinition) PolicyConfig() (fportfolio.PortfolioPolicyConfig, error) {
	c := fportfolio.PortfolioPolicyConfig{Policy: d.EffectivePolicy(), PolicyParams: d.PolicyParams, LongNotional: d.LongNotional, ShortNotional: d.ShortNotional}
	if d.Rebalance != nil {
		c.Rebalance = *d.Rebalance
	}
	if d.Selection != nil {
		c.Selection = *d.Selection
	} else {
		if d.LongNotional > 0 {
			c.Selection.LongK = d.K
		}
		if d.ShortNotional > 0 {
			c.Selection.ShortK = d.K
		}
	}
	if c.Selection.LongMinScore == nil && d.LongMinScore != nil {
		v := *d.LongMinScore
		c.Selection.LongMinScore = &v
	}
	if c.Selection.ShortMaxScore == nil && d.ShortMaxScore != nil {
		v := *d.ShortMaxScore
		c.Selection.ShortMaxScore = &v
	}
	if c.Selection.UnfilledSlotPolicy == "" && d.UnfilledSlotPolicy != "" {
		c.Selection.UnfilledSlotPolicy = d.UnfilledSlotPolicy
	}
	if d.Holding != nil {
		c.Holding = *d.Holding
	}
	if d.Transition != nil {
		c.Transition = *d.Transition
	}
	if d.Allocation != nil {
		c.Allocation = *d.Allocation
	}
	if c.Allocation.AssetCap == 0 && d.AssetCap > 0 {
		c.Allocation.AssetCap = d.AssetCap
	}
	if c.Allocation.DriftThreshold == 0 && c.Rebalance.DriftThreshold == 0 && d.DriftThreshold > 0 {
		c.Allocation.DriftThreshold = d.DriftThreshold
	}
	return fportfolio.NormalizePortfolioPolicyConfig(c)
}

func (d PortfolioDefinition) EffectiveDriftThreshold() float64 {
	if d.Allocation != nil && d.Allocation.DriftThreshold > 0 {
		return d.Allocation.DriftThreshold
	}
	if d.Rebalance != nil && d.Rebalance.DriftThreshold > 0 {
		return d.Rebalance.DriftThreshold
	}
	return d.DriftThreshold
}

func (d PortfolioDefinition) ValidatePolicy() error {
	if d.LongMinScore != nil && (!stats.IsFinite(*d.LongMinScore)) {
		return errors.New("research: non-finite portfolio long_min_score")
	}
	if d.ShortMaxScore != nil && (!stats.IsFinite(*d.ShortMaxScore)) {
		return errors.New("research: non-finite portfolio short_max_score")
	}
	if d.UnfilledSlotPolicy != "" && d.UnfilledSlotPolicy != "cash" && d.UnfilledSlotPolicy != "rescale" {
		return errors.New("research: unknown portfolio unfilled_slot_policy")
	}
	if d.AssetCap < 0 || !stats.IsFinite(d.AssetCap) {
		return errors.New("research: invalid portfolio asset_cap")
	}
	if d.Universe != nil {
		if _, err := finputs.NormalizeRollingUniverseConfig(*d.Universe); err != nil {
			return err
		}
	}
	if d.DriftThreshold < 0 || d.DriftThreshold >= 1 || !stats.IsFinite(d.DriftThreshold) {
		return errors.New("research: portfolio drift_threshold must be in [0,1)")
	}
	if d.EffectivePolicy() == "" {
		if d.PolicyParams != nil {
			return errors.New("research: portfolio policy_params requires an explicit policy")
		}
		return nil
	}
	_, err := d.PolicyConfig()
	return err
}

// ResolvePolicy makes defaults part of reproducible strategy identity only for
// strategies that opt into the policy contract (explicitly or via sub-blocks).
func (d PortfolioDefinition) ResolvePolicy() (PortfolioDefinition, error) {
	if err := d.ValidatePolicy(); err != nil {
		return d, err
	}
	ep := d.EffectivePolicy()
	if ep == "" {
		cp := ClonePortfolioDefinition(d)
		if cp.Universe != nil {
			norm, err := finputs.NormalizeRollingUniverseConfig(*cp.Universe)
			if err != nil {
				return d, err
			}
			if norm.Enabled() {
				cp.Universe = &norm
			} else {
				cp.Universe = nil
			}
		}
		return cp, nil
	}
	c, err := d.PolicyConfig()
	if err != nil {
		return d, err
	}
	d = ClonePortfolioDefinition(d)
	if d.Universe != nil {
		norm, err := finputs.NormalizeRollingUniverseConfig(*d.Universe)
		if err != nil {
			return d, err
		}
		if norm.Enabled() {
			d.Universe = &norm
		} else {
			d.Universe = nil
		}
	}
	d.Policy = ep
	if d.Policy == "lifecycle-v1" {
		d.Rebalance = &c.Rebalance
		d.Selection = &c.Selection
		d.Holding = &c.Holding
		d.Transition = &c.Transition
		d.Allocation = &c.Allocation
	}
	return d, nil
}

// PortfolioPolicyBuild turns a PortfolioDefinition into the policy configuration the portfolio engine runs.
type PortfolioPolicyBuild func(PortfolioDefinition) (fportfolio.PortfolioPolicyConfig, error)

// PortfolioPolicyDefinition is the shared Definition of a portfolio: its numeric knobs as a ParamSchema (which
// drive validation and scans) and Build, the PortfolioDefinition -> policy config mapping. The schema covers the
// flat knobs; nested Selection/Holding/Transition/Allocation blocks stay structured fields.
func PortfolioPolicyDefinition() defs.Definition[PortfolioPolicyBuild] {
	zero, one := 0.0, 1.0
	return defs.Definition[PortfolioPolicyBuild]{
		Name: "portfolio-policy", Version: "1",
		Schema: defs.Schema{
			{Name: "k", Type: defs.Integer, Path: "K", Default: 0, Minimum: &zero, Description: "Positions per side."},
			{Name: "long_notional", Type: defs.Number, Path: "LongNotional", Default: 0.0, Minimum: &zero, Description: "Long book notional."},
			{Name: "short_notional", Type: defs.Number, Path: "ShortNotional", Default: 0.0, Minimum: &zero, Description: "Short book notional."},
			{Name: "asset_cap", Type: defs.Number, Path: "AssetCap", Default: 0.0, Minimum: &zero, Description: "Per-asset weight cap; 0 disables."},
			{Name: "drift_threshold", Type: defs.Number, Path: "DriftThreshold", Default: 0.0, Minimum: &zero, Maximum: &one, Description: "Rebalance drift threshold in [0,1)."},
		},
		Build: func(d PortfolioDefinition) (fportfolio.PortfolioPolicyConfig, error) { return d.PolicyConfig() },
	}
}

// WithParams returns a copy of the definition with the named knobs of PortfolioPolicyDefinition's schema
// replaced. Unknown names, out-of-range or non-integer values are rejected by the schema.
func (d PortfolioDefinition) WithParams(values map[string]float64) (PortfolioDefinition, error) {
	schema := PortfolioPolicyDefinition().Schema
	if err := schema.Validate(values); err != nil {
		return d, err
	}
	d = ClonePortfolioDefinition(d)
	for name, v := range values {
		switch name {
		case "k":
			d.K = int(v)
		case "long_notional":
			d.LongNotional = v
		case "short_notional":
			d.ShortNotional = v
		case "asset_cap":
			d.AssetCap = v
		case "drift_threshold":
			if v >= 1 {
				return d, errors.New("research: portfolio drift_threshold must be in [0,1)")
			}
			d.DriftThreshold = v
		}
	}
	return d, nil
}
