package backtest

import (
	"context"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/workspace/report"
	wresearch "github.com/banbox/banbot/web/workspace/research"
	"slices"
	"time"
)

func (s *Handlers) inspectBacktestCoverage(ctx context.Context, spec *config.RunSpec, inspection *common.BacktestInspection) {
	if !slices.Contains(inspection.Engines, config.EngineTimeSeries) {
		return
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	inspection.DataCoverage, inspection.DataChecked = wresearch.BacktestCoverage(ctx, s.Data, s.DataDir(), report.TaskConfig(spec),
		spec.Config().RunPolicy, spec.Engines())
	if inspection.DataChecked {
		inspection.Warnings = slices.DeleteFunc(inspection.Warnings, func(issue common.PreflightIssue) bool {
			return issue.Code == "data_not_checked"
		})
	}
}
