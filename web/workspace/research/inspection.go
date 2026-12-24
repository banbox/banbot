package research

import (
	"path/filepath"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
)

// StrategyInspection is the resolved view of one run_policy entry.
type StrategyInspection struct {
	Engine    string                   `json:"engine"`
	Name      string                   `json:"name"`
	ID        string                   `json:"id"`
	Account   string                   `json:"account"`
	TimeFrame string                   `json:"timeframe,omitempty"`
	Resolved  map[string]ResolvedValue `json:"resolved,omitempty"`
}

// ResolvedValue is an effective configuration value and where it came from.
type ResolvedValue struct {
	Value  any                `json:"value"`
	Origin config.FieldOrigin `json:"origin"`
}

// PreflightIssue is a non-fatal finding of a preflight.
type PreflightIssue struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// Inspection is the static preflight report of a backtest configuration. DataChecked reports
// whether the explicit time-series coverage checks completed.
type Inspection struct {
	Version         int                           `json:"version"`
	Engines         []string                      `json:"engines"`
	ExecutionMode   string                        `json:"execution_mode"`
	DataChecked     bool                          `json:"data_checked"`
	DataCoverage    []Coverage                    `json:"data_coverage,omitempty"`
	DataCheck       *DataCheck                    `json:"data_check,omitempty"`
	Strategies      []StrategyInspection          `json:"strategies"`
	Warnings        []PreflightIssue              `json:"warnings"`
	Origins         map[string]config.FieldOrigin `json:"origins"`
	EffectiveConfig string                        `json:"effective_config"`
}

// RemapSources rewrites the origin sources of the report from the snapshot files (local) back to
// the names the client submitted (names, index-aligned with local). LoadRunSpec may record
// symlink-resolved paths (e.g. /var -> /private/var on macOS), so both forms are matched.
func (in *Inspection) RemapSources(local, names []string) {
	resolved := make([]string, len(local))
	for i, path := range local {
		resolved[i] = path
		if real, err := filepath.EvalSymlinks(path); err == nil {
			resolved[i] = real
		}
	}
	remap := func(origin config.FieldOrigin) config.FieldOrigin {
		for i, path := range local {
			if origin.Source == path || origin.Source == resolved[i] {
				origin.Source = names[i]
				break
			}
		}
		return origin
	}
	for field, origin := range in.Origins {
		in.Origins[field] = remap(origin)
	}
	for _, strategy := range in.Strategies {
		for field, value := range strategy.Resolved {
			value.Origin = remap(value.Origin)
			strategy.Resolved[field] = value
		}
	}
}

// StrategyCatalog lists the strategy definitions and backtest modes this build offers.
type StrategyCatalog struct {
	Version             int                         `json:"version"`
	Engines             []string                    `json:"engines"`
	Definitions         []string                    `json:"definitions"`
	PortfolioBuilders   []string                    `json:"portfolio_builders"`
	FactorStrategies    []runner.DefinitionMetadata `json:"factor_strategies"`
	BacktestModes       []runner.Mode               `json:"backtest_modes"`
	MixedMode           runner.Mode                 `json:"mixed_mode"`
	ResearchTasks       bool                        `json:"research_tasks"`
	LiveBindingRequired bool                        `json:"live_binding_required"`
}

// Catalog describes the strategy definitions registered in this build.
func Catalog() StrategyCatalog {
	definitions, portfolios := runner.DefinitionCatalog()
	factors := make([]runner.DefinitionMetadata, 0, len(definitions))
	for _, name := range definitions {
		metadata, _ := runner.DescribeDefinition(name)
		factors = append(factors, metadata)
	}
	return StrategyCatalog{
		Version: 1, Engines: []string{config.EngineTimeSeries, config.EngineFactor},
		Definitions: definitions, PortfolioBuilders: portfolios, FactorStrategies: factors,
		BacktestModes: []runner.Mode{runner.Weights, runner.Events}, MixedMode: runner.Events,
		ResearchTasks: false, LiveBindingRequired: true,
	}
}
