package backtest

import (
	"context"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/workspace/artifact"
	wresearch "github.com/banbox/banbot/web/workspace/research"
)

var errPreflightUnavailable = wresearch.ErrPreflightUnavailable

type PreflightArgs struct {
	Configs map[string]string `json:"configs" validate:"required"`
	Paths   []string          `json:"paths,omitempty"`
}

func (s *Handlers) loadBacktestRunSpec(paths []string) (*config.Spec, *config.Config, []byte, error) {
	return wresearch.LoadRunSpec(s.DataDir(), s.RequestEnv, paths, s.backtestPreflight)
}

func (s *Handlers) BacktestPreflightInspection(ctx context.Context, args *PreflightArgs) (*common.BacktestInspection, error) {
	if len(args.Paths) == 0 {
		args.Paths = DefaultConfigPaths(args.Configs)
	}
	return wresearch.InspectBacktest(ctx, s.Data, s.DataDir(), s.RequestEnv, s.ProjectPath, args.Configs, args.Paths, s.inspectBacktest)
}

func DefaultConfigPaths(configs map[string]string) []string { return artifact.DefaultPaths(configs) }
