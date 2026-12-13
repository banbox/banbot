package dev

import (
	"context"

	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/workspace/devapi"
)

func (s *DevServer) registerMCPResources(r *mcp.Registry) {
	devapi.RegisterResources(r, devapi.ReportReaders{
		BacktestSummary: func(ctx context.Context, id int64, source *mcp.Source) (any, error) {
			return s.backtest.Report.ReportResource(ctx, id, 0, source)
		},
		BacktestConfig: s.backtest.Report.ConfigResource,
		OptimizeTrials: s.research.McpOptimizeTrialsResource,
	})
}
