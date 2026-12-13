package backtest

import (
	"context"
	"errors"
	"os"
	"slices"
	"sort"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
)

var errPreflightUnavailable = errors.New("static preflight is not configured")

type PreflightArgs struct {
	Configs map[string]string `json:"configs" validate:"required"`
	Paths   []string          `json:"paths,omitempty"`
}

func (s *Handlers) BacktestPreflightInspection(ctx context.Context, args *PreflightArgs) (*common.BacktestInspection, error) {
	if s.inspectBacktest == nil {
		return nil, errPreflightUnavailable
	}
	if len(args.Paths) == 0 {
		args.Paths = DefaultConfigPaths(args.Configs)
	}
	dir, paths, err := runcfg.Prepare(s.ProjectPath, args.Configs, args.Paths)
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(dir)
	spec, specErr := config.LoadSpec(&config.LoadOptions{Configs: paths, NoDefault: true, DataDir: s.DataDir()}, false)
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

func DefaultConfigPaths(configs map[string]string) []string {
	paths := make([]string, 0, len(configs))
	for path := range configs {
		paths = append(paths, path)
	}
	sort.Strings(paths)
	return paths
}
