package runner

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"

	"github.com/banbox/banbot/pkg/stats"

	fcore "github.com/banbox/banbot/factor/core"
	fportfolio "github.com/banbox/banbot/factor/portfolio"
	"github.com/banbox/banbot/factor/research"
)

// ModelBuilderConfig declares the exact training-data manifest expected at
// inference. Artifacts may contain successive rolling-window versions; their
// training and publication boundaries determine selection, never future scores.
type ModelBuilderConfig struct {
	ManifestID string
	Artifacts  []research.ModelArtifact
}

func (rg *Registry) RegisterModelPortfolioBuilder(name string, config ModelBuilderConfig) error {
	if config.ManifestID == "" || len(config.Artifacts) == 0 {
		return errors.New("runner: model builder needs training manifest and artifacts")
	}
	raw, err := json.Marshal(config)
	if err != nil {
		return err
	}
	var frozen ModelBuilderConfig
	if err = json.Unmarshal(raw, &frozen); err != nil {
		return err
	}
	for _, artifact := range frozen.Artifacts {
		if artifact.ManifestID != frozen.ManifestID {
			return errors.New("runner: model builder artifact manifest mismatch")
		}
		if _, err := rg.Models.Restore(artifact, max(artifact.AvailableAt, artifact.Window.End+1)); err != nil {
			return err
		}
	}
	slices.SortFunc(frozen.Artifacts, func(a, b research.ModelArtifact) int {
		if a.AvailableAt < b.AvailableAt {
			return -1
		}
		if a.AvailableAt > b.AvailableAt {
			return 1
		}
		if a.ID < b.ID {
			return -1
		}
		if a.ID > b.ID {
			return 1
		}
		return 0
	})
	raw, err = json.Marshal(frozen)
	if err != nil {
		return err
	}
	sum := sha256.Sum256(raw)
	fingerprint := hex.EncodeToString(sum[:])
	err = rg.RegisterPortfolioBuilder(name, func(frame fcore.Frame, universe fcore.Universe, spec fportfolio.PortfolioSpec, definition research.PortfolioDefinition) (*fportfolio.TargetPortfolio, []fportfolio.Diagnostic, error) {
		if frame.SnapshotID != spec.SnapshotID || frame.PlanHash != spec.FactorPlanHash || frame.DecisionTime != spec.DecisionTime || universe.Version != spec.UniverseVersion {
			return nil, nil, errors.New("runner: model builder frame identity mismatch")
		}
		var selected *research.ModelArtifact
		for i := range frozen.Artifacts {
			artifact := &frozen.Artifacts[i]
			if artifact.AvailableAt <= frame.DecisionTime && artifact.Window.End < frame.DecisionTime {
				selected = artifact
			}
		}
		if selected == nil {
			return nil, []fportfolio.Diagnostic{{Code: "model-unavailable", Detail: "no model artifact is matured and published at this decision"}}, nil
		}
		predictor, err := rg.Models.Restore(*selected, frame.DecisionTime)
		if err != nil {
			return nil, nil, err
		}
		scores := map[int32]fcore.Numeric{}
		for _, sid := range universe.Investable {
			features := make([]float64, len(selected.Features))
			status := fcore.Valid
			for i, column := range selected.Features {
				v, exists := frame.Values[column][sid]
				if !exists {
					status = fcore.Missing
					break
				}
				if v.Validity != fcore.Valid {
					status = v.Validity
					break
				}
				if !stats.IsFinite(v.Value) {
					status = fcore.NonFinite
					break
				}
				features[i] = v.Value
			}
			if status != fcore.Valid {
				scores[sid] = fcore.Numeric{Validity: status}
				continue
			}
			value, err := predictor.Predict(features)
			if err != nil {
				return nil, nil, err
			}
			if !stats.IsFinite(value) {
				return nil, nil, errors.New("runner: nonfinite model output")
			}
			scores[sid] = fcore.Numeric{Value: value, Validity: fcore.Valid}
		}
		prediction := fcore.CloneFrame(frame)
		prediction.Values["model-score"] = scores
		diagnostics := []fportfolio.Diagnostic{{Code: "model-inference-v1", Detail: fmt.Sprintf("artifact=%s builder=%s trained-through=%d published=%d", selected.ID, fingerprint, selected.Window.End, selected.AvailableAt)}}
		spec.Diagnostics = append(spec.Diagnostics, diagnostics...)
		var target *fportfolio.TargetPortfolio
		var selection []fportfolio.Diagnostic
		if definition.Policy != "" {
			policy, policyErr := definition.PolicyConfig()
			if policyErr != nil {
				return nil, nil, policyErr
			}
			target, selection, err = fportfolio.SelectPortfolioScore(prediction, universe, spec, policy, "model-score", nil)
		} else {
			target, selection, err = fportfolio.TopBottomKNotional(prediction, "model-score", universe, spec, definition.K, definition.LongNotional, definition.ShortNotional)
		}
		return target, append(diagnostics, selection...), err
	})
	if err != nil {
		return err
	}
	return rg.RegisterPortfolioBuilderIdentity(name, fingerprint)
}
