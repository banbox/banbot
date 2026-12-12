package dev

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/workspace/runcfg"
	"os"
	"slices"
	"sort"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/workspace/report"
)

var errPreflightUnavailable = errors.New("static preflight is not configured")

type preflightArgs struct {
	Configs map[string]string `json:"configs" validate:"required"`
	Paths   []string          `json:"paths,omitempty"`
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
	inspection.RemapSources(paths, args.Paths)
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
