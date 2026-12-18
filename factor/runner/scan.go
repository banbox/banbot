package runner

import (
	"context"
	"errors"
	"fmt"
	"maps"

	"github.com/banbox/banbot/factor/research"
	"github.com/banbox/banbot/internal/defs"
)

type PortfolioTrial struct {
	Name      string
	Portfolio research.PortfolioDefinition
}
type PortfolioTrialResult struct {
	Name   string
	Result Result
}

// ScanPortfolioTrials runs a bounded parameter grid over one archived input.
// Compatible variants share one DAG, with private books and policy states.
// Selection of a winning variant belongs to a later, separate training window.
func ScanPortfolioTrials(ctx context.Context, base Config, trials []PortfolioTrial, maximum int) ([]PortfolioTrialResult, error) {
	if maximum <= 0 || len(trials) == 0 || len(trials) > maximum || maximum > 10000 {
		return nil, errors.New("runner: portfolio scan exceeds explicit trial budget")
	}
	if base.Mode != Weights {
		return nil, errors.New("runner: portfolio scan requires isolated weights simulations")
	}
	configs := make([]Config, len(trials))
	names := map[string]bool{}
	for i, trial := range trials {
		if trial.Name == "" || names[trial.Name] {
			return nil, errors.New("runner: portfolio trials require unique names")
		}
		names[trial.Name] = true
		config, err := CloneConfig(base)
		if err != nil {
			return nil, err
		}
		config.Manifest.Portfolio = research.ClonePortfolioDefinition(trial.Portfolio)
		config.AllocationDefaulted = false // decided again from the trial's own allocation
		if trial.Portfolio.Builder != base.Manifest.Portfolio.Builder {
			config.PortfolioBuilder = nil
		}
		config.StrategyID = fmt.Sprintf("%s-trial-%d", base.StrategyID, i+1)
		config.ArtifactPath = ""
		configs[i] = config
	}
	results, err := RunMany(ctx, configs, make([]Sink, len(trials)), make([]Output, len(trials)))
	if err != nil {
		return nil, err
	}
	output := make([]PortfolioTrialResult, len(results))
	for i, result := range results {
		output[i] = PortfolioTrialResult{Name: trials[i].Name, Result: result}
	}
	return output, nil
}

// DefinitionSchema returns the ParamSchema declared by this Config's definition (empty when it declares none).
func (c Config) DefinitionSchema() defs.Schema {
	name := c.Definition
	if name == "" {
		name = "momentum-vol"
	}
	schema, _ := c.registry().DefinitionSchema(name)
	return schema
}

// ParamPoint is one named parameter set of a ScanParameters grid.
type ParamPoint struct {
	Name   string
	Values map[string]float64
}

// ParamPointResult is the Result of one ParamPoint.
type ParamPointResult struct {
	Name   string
	Values map[string]float64
	Result Result
}

// ScanParameters runs a bounded grid of parameter points over one archived input, like ScanPortfolioTrials, but
// the variants are run parameters: every point is validated against schema (unknown names, bounds, integrality,
// booleans) and layered over the base Manifest.Parameters. A nil schema uses the Config's definition schema.
// Points that differ only in values share one DAG when the plan is parameter-independent.
func ScanParameters(ctx context.Context, base Config, schema defs.Schema, points []ParamPoint, maximum int) ([]ParamPointResult, error) {
	if maximum <= 0 || len(points) == 0 || len(points) > maximum || maximum > 10000 {
		return nil, errors.New("runner: parameter scan exceeds explicit trial budget")
	}
	if base.Mode != Weights {
		return nil, errors.New("runner: parameter scan requires isolated weights simulations")
	}
	if schema == nil {
		schema = base.DefinitionSchema()
	}
	configs := make([]Config, len(points))
	names := map[string]bool{}
	for i, point := range points {
		if point.Name == "" || names[point.Name] {
			return nil, errors.New("runner: parameter points require unique names")
		}
		names[point.Name] = true
		if err := schema.Validate(point.Values); err != nil {
			return nil, fmt.Errorf("runner: point %q: %w", point.Name, err)
		}
		config, err := CloneConfig(base)
		if err != nil {
			return nil, err
		}
		merged := maps.Clone(config.Manifest.Parameters)
		if merged == nil {
			merged = make(map[string]float64, len(point.Values))
		}
		maps.Copy(merged, point.Values)
		config.Manifest.Parameters = merged
		config.StrategyID = fmt.Sprintf("%s-trial-%d", base.StrategyID, i+1)
		config.ArtifactPath = ""
		configs[i] = config
	}
	results, err := RunMany(ctx, configs, make([]Sink, len(points)), make([]Output, len(points)))
	if err != nil {
		return nil, err
	}
	output := make([]ParamPointResult, len(results))
	for i, result := range results {
		output[i] = ParamPointResult{Name: points[i].Name, Values: maps.Clone(points[i].Values), Result: result}
	}
	return output, nil
}
