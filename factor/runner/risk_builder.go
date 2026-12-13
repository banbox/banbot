package runner

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/banbox/banbot/pkg/stats"
	"github.com/banbox/banbot/pkg/stats/risk"

	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
)

type RiskBuilderConfig struct {
	ScoreColumn, VolatilityColumn                                     string
	RiskAversion, Gross, MaxWeight, MaxNet, MaxBeta, VolatilityTarget float64
	LongOnly, LimitNet, LimitBeta                                     bool
	Groups                                                            map[int32]string
	GroupCaps                                                         map[string]float64
	Beta                                                              map[int32]float64
	// A pre-fitted covariance uses fixed asset ordering and explicit publication.
	SIDs                     []int32
	Covariance               [][]float64
	TrainingEnd, AvailableAt int64
}

// RegisterRiskPortfolioBuilder installs an immutable native Go builder. The
// selected registered name must be versioned with its configuration; the
// config hash is emitted in every target's diagnostic evidence. Turnover is a
// stateful policy constraint, so this stateless builder does not infer it.
func (rg *Registry) RegisterRiskPortfolioBuilder(name string, config RiskBuilderConfig) error {
	b, err := newRiskBuilder(config)
	if err != nil {
		return err
	}
	if err = rg.RegisterPortfolioBuilder(name, b.build); err != nil {
		return err
	}
	return rg.RegisterPortfolioBuilderIdentity(name, b.fingerprint)
}

// riskBuilder is the frozen configuration behind one registered risk builder.
type riskBuilder struct {
	frozen      RiskBuilderConfig
	indices     map[int32]int
	fingerprint string
}

// newRiskBuilder deep-copies and validates config and fingerprints it.
func newRiskBuilder(config RiskBuilderConfig) (*riskBuilder, error) {
	raw, err := json.Marshal(config)
	if err != nil {
		return nil, err
	}
	var frozen RiskBuilderConfig
	if err = json.Unmarshal(raw, &frozen); err != nil {
		return nil, err
	}
	if frozen.RiskAversion <= 0 || frozen.Gross <= 0 || !stats.IsFinite(frozen.RiskAversion) {
		return nil, errors.New("runner: risk builder needs risk aversion and gross budget")
	}
	if frozen.ScoreColumn == "" {
		frozen.ScoreColumn = "score"
	}
	if frozen.VolatilityColumn == "" && len(frozen.Covariance) == 0 {
		return nil, errors.New("runner: risk builder needs visible volatility or fitted covariance")
	}
	if len(frozen.Covariance) > 0 && (len(frozen.SIDs) != len(frozen.Covariance) || frozen.TrainingEnd <= 0 || frozen.AvailableAt < frozen.TrainingEnd) {
		return nil, errors.New("runner: risk covariance requires PIT publication and asset identity")
	}
	indices := map[int32]int{}
	for i, sid := range frozen.SIDs {
		if sid <= 0 {
			return nil, errors.New("runner: invalid risk SID")
		}
		if _, exists := indices[sid]; exists {
			return nil, errors.New("runner: duplicate risk SID")
		}
		indices[sid] = i
	}
	raw, err = json.Marshal(frozen)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(raw)
	return &riskBuilder{frozen: frozen, indices: indices, fingerprint: hex.EncodeToString(sum[:])}, nil
}

// riskAssets are the per-asset optimizer inputs in ascending SID order.
type riskAssets struct {
	assets                     []int32
	expected, variances, betas []float64
	groups                     []string
}

// build is the registered PortfolioBuilder: it optimizes the visible scores
// under the frozen constraints and emits the optimizer evidence diagnostic.
func (b *riskBuilder) build(frame fcore.Frame, universe fcore.Universe, spec fportfolio.PortfolioSpec, _ research.PortfolioDefinition) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error) {
	frozen := &b.frozen
	if frame.SnapshotID != spec.SnapshotID || frame.PlanHash != spec.FactorPlanHash || frame.DecisionTime != spec.DecisionTime || universe.Version != spec.UniverseVersion {
		return nil, nil, errors.New("runner: risk builder frame identity mismatch")
	}
	if len(frozen.Covariance) > 0 && (frozen.AvailableAt > frame.DecisionTime || frozen.TrainingEnd >= frame.DecisionTime) {
		return nil, nil, errors.New("runner: covariance not visible at decision")
	}
	in, err := b.selectAssets(frame, universe)
	if err != nil {
		return nil, nil, err
	}
	if len(in.assets) == 0 {
		return nil, []fportfolio.Diagnostic{{Code: "risk-empty-universe", Detail: "no tradable asset with valid score and risk estimate"}}, nil
	}
	covariance, err := b.covariance(in)
	if err != nil {
		return nil, nil, err
	}
	result, err := risk.Optimize(risk.OptimizeSpec{ExpectedReturns: in.expected, Covariance: covariance, RiskAversion: frozen.RiskAversion, Constraints: risk.Constraints{Gross: frozen.Gross, MaxWeight: frozen.MaxWeight, MaxNet: frozen.MaxNet, MaxBeta: frozen.MaxBeta, VolatilityTarget: frozen.VolatilityTarget, LongOnly: frozen.LongOnly, LimitNet: frozen.LimitNet, LimitBeta: frozen.LimitBeta, Groups: in.groups, GroupCaps: frozen.GroupCaps, Beta: in.betas}})
	if err != nil {
		return nil, nil, err
	}
	diagnostics := []fportfolio.Diagnostic{{Code: "risk-optimizer-v1", Detail: fmt.Sprintf("config=%s status=%s gross=%g cash=%g volatility=%g iterations=%d", b.fingerprint, result.Status, result.Gross, result.Cash, result.Volatility, result.Iterations)}}
	if result.Status != "feasible" {
		return nil, diagnostics, fmt.Errorf("runner: risk optimizer constraints infeasible: %v", result.Violations)
	}
	targets := map[int32]float64{}
	for i, sid := range in.assets {
		targets[sid] = result.Weights[i]
	}
	spec.Diagnostics = append(spec.Diagnostics, diagnostics...)
	target, err := fportfolio.NewTargetPortfolio(spec, targets)
	return target, diagnostics, err
}

// selectAssets keeps the tradable investable SIDs with a valid score and a
// risk estimate (volatility column or fitted covariance identity).
func (b *riskBuilder) selectAssets(frame fcore.Frame, universe fcore.Universe) (riskAssets, error) {
	frozen := &b.frozen
	tradable := map[int32]bool{}
	for _, sid := range universe.Tradable {
		tradable[sid] = true
	}
	sids := slices.Clone(universe.Investable)
	slices.Sort(sids)
	sids = slices.Compact(sids)
	// Presized: the result escapes through the return, so growth by append would
	// cost several heap allocations per slice on every decision.
	in := riskAssets{assets: make([]int32, 0, len(sids)), expected: make([]float64, 0, len(sids)), variances: make([]float64, 0, len(sids)), groups: make([]string, 0, len(sids))}
	if frozen.LimitBeta {
		in.betas = make([]float64, 0, len(sids))
	}
	for _, sid := range sids {
		value, exists := frame.Values[frozen.ScoreColumn][sid]
		if !tradable[sid] || !exists || value.Validity != fcore.Valid || !stats.IsFinite(value.Value) {
			continue
		}
		variance := 0.0
		if len(frozen.Covariance) == 0 {
			v, exists := frame.Values[frozen.VolatilityColumn][sid]
			if !exists || v.Validity != fcore.Valid || v.Value <= 0 || !stats.IsFinite(v.Value) {
				continue
			}
			variance = v.Value * v.Value
		} else if _, exists := b.indices[sid]; !exists {
			continue
		}
		if frozen.LimitBeta {
			beta, exists := frozen.Beta[sid]
			if !exists {
				return riskAssets{}, errors.New("runner: missing declared beta exposure")
			}
			in.betas = append(in.betas, beta)
		}
		in.assets = append(in.assets, sid)
		in.expected = append(in.expected, value.Value)
		in.variances = append(in.variances, variance)
		in.groups = append(in.groups, frozen.Groups[sid])
	}
	return in, nil
}

// covariance returns the diagonal volatility covariance or the fitted one
// restricted to the selected assets.
func (b *riskBuilder) covariance(in riskAssets) ([][]float64, error) {
	frozen := &b.frozen
	covariance := make([][]float64, len(in.assets))
	for i, sid := range in.assets {
		covariance[i] = make([]float64, len(in.assets))
		if len(frozen.Covariance) == 0 {
			covariance[i][i] = in.variances[i]
			continue
		}
		row := frozen.Covariance[b.indices[sid]]
		if len(row) != len(frozen.SIDs) {
			return nil, errors.New("runner: invalid fitted covariance dimensions")
		}
		for j, other := range in.assets {
			covariance[i][j] = row[b.indices[other]]
		}
	}
	return covariance, nil
}
