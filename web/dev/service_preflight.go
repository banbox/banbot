package dev

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"os"
	"path/filepath"
	"slices"
	"sort"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/factor/runner"
	"github.com/banbox/banbot/web/workspace/report"
)

var errPreflightUnavailable = errors.New("static preflight is not configured")

type preflightArgs struct {
	Configs map[string]string `json:"configs" validate:"required"`
	Paths   []string          `json:"paths,omitempty"`
}

// strategyCatalogData lists the strategy definitions and backtest modes this build offers.
type strategyCatalogData struct {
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

func strategyCatalog() strategyCatalogData {
	definitions, portfolios := runner.DefinitionCatalog()
	factors := make([]runner.DefinitionMetadata, 0, len(definitions))
	for _, name := range definitions {
		metadata, _ := runner.DescribeDefinition(name)
		factors = append(factors, metadata)
	}
	return strategyCatalogData{
		Version: 1, Engines: []string{config.EngineTimeSeries, config.EngineFactor},
		Definitions: definitions, PortfolioBuilders: portfolios, FactorStrategies: factors,
		BacktestModes: []runner.Mode{runner.Weights, runner.Events}, MixedMode: runner.Events,
		ResearchTasks: false, LiveBindingRequired: true,
	}
}

func (s *DevServer) backtestPreflightInspection(ctx context.Context, args *preflightArgs) (*BacktestInspection, error) {
	if s.inspectBacktest == nil {
		return nil, errPreflightUnavailable
	}
	if len(args.Paths) == 0 {
		args.Paths = defaultConfigPaths(args.Configs)
	}
	dir, paths, err := runcfg.Prepare(s.parsePath, args.Configs, args.Paths)
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	spec, specErr := config.LoadRunSpec(&config.CmdArgs{Configs: paths, NoDefault: true, DataDir: s.DataDir()}, false)
	if specErr != nil {
		return nil, specErr
	}
	inspection, err := s.inspectBacktest(spec)
	if err != nil {
		return nil, err
	}
	if slices.Contains(spec.Engines(), config.EngineTimeSeries) {
		if err := runcfg.ValidateTimeSeries(report.TaskConfig(spec)); err != nil {
			return nil, err
		}
	}
	inspection.Origins = spec.Origins()
	// LoadRunSpec may record symlink-resolved sources (e.g. /var -> /private/var on macOS).
	resolved := make([]string, len(paths))
	for index, path := range paths {
		resolved[index] = path
		if real, err := filepath.EvalSymlinks(path); err == nil {
			resolved[index] = real
		}
	}
	remap := func(origin config.FieldOrigin) config.FieldOrigin {
		for index, path := range paths {
			if origin.Source == path || origin.Source == resolved[index] {
				origin.Source = args.Paths[index]
				break
			}
		}
		return origin
	}
	for field, origin := range inspection.Origins {
		inspection.Origins[field] = remap(origin)
	}
	for _, strategy := range inspection.Strategies {
		for field, value := range strategy.Resolved {
			value.Origin = remap(value.Origin)
			strategy.Resolved[field] = value
		}
	}
	s.inspectBacktestCoverage(ctx, spec, inspection)
	return inspection, nil
}

func defaultConfigPaths(configs map[string]string) []string {
	paths := make([]string, 0, len(configs))
	for path := range configs {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}
