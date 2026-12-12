package dev

import (
	"context"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"slices"
	"time"

	"github.com/banbox/banbot/config"
)

// backtestCoverage is one row of the stored-data coverage a preflight report carries.
type backtestCoverage = wresearch.Coverage

func (s *DevServer) inspectBacktestCoverage(ctx context.Context, spec *config.RunSpec, report *BacktestInspection) {
	if !slices.Contains(report.Engines, config.EngineTimeSeries) {
		return
	}
	cfg := backtestTaskConfig(spec)
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	rows, complete := s.backtestCoverage(ctx, cfg, spec)
	report.DataCoverage, report.DataChecked = rows, complete
	if complete {
		report.Warnings = slices.DeleteFunc(report.Warnings, func(issue PreflightIssue) bool {
			return issue.Code == "data_not_checked"
		})
	}
}

func (s *DevServer) backtestCoverage(ctx context.Context, cfg *config.Config, spec *config.RunSpec) ([]backtestCoverage, bool) {
	if s == nil {
		return nil, false
	}
	return wresearch.BacktestCoverage(ctx, s.Data, s.DataDir(), cfg, spec.Config().RunPolicy, spec.Engines())
}
