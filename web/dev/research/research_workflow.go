package research

import (
	"context"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	wresearch "github.com/banbox/banbot/web/workspace/research"
)

// SetResearchRoot allows research runs below root in addition to the run that owns this server's workspace.
func (s *Handlers) SetResearchRoot(root string) error {
	real, err := wresearch.ResolveRoot(root)
	if err == nil && real != "" {
		s.researchRoot = real
	}
	return err
}

// researchSpace decides which run directories this server may open.
func (s *Handlers) researchSpace() wresearch.Space {
	return wresearch.Space{Root: s.researchRoot, Project: s.GetRootDir, DataDir: s.DataDir}
}

func (s *Handlers) researchWorkflow() wresearch.Workflow {
	return wresearch.Workflow{Space: s.researchSpace(), Backend: s.ResearchBackend(), Bars: s.ResearchBarSource()}
}

// ResearchBackend submits the backtests of a research run as tasks of this server.
func (s *Handlers) ResearchBackend() research.BacktestBackend {
	return wresearch.Backtests{
		PreflightFn: func(ctx context.Context, input research.BacktestInput) (bool, int, any, error) {
			report, err := s.bt.BacktestPreflightInspection(ctx, &backtest.PreflightArgs{Configs: input.Configs, Paths: input.Paths})
			if err != nil {
				return false, 0, nil, err
			}
			report.EffectiveConfig = ""
			return report.DataChecked, len(report.Warnings), report, nil
		},
		SubmitFn: func(ctx context.Context, input research.BacktestInput, key string) (int64, error) {
			payload := &backtest.RunBacktestArgs{Configs: input.Configs, Paths: input.Paths}
			submission, err := common.NewMCPSubmission("backtest", key, payload)
			if err != nil {
				return 0, err
			}
			task, err := s.bt.SubmitBacktest(ctx, payload, submission)
			if err != nil {
				return 0, err
			}
			return task.ID, nil
		},
		TaskFn: func(ctx context.Context, id int64) (any, error) {
			return s.bt.McpGetTask(ctx, backtest.McpTaskStatusArgs{TaskID: id}, &mcp.Source{})
		},
		SummaryFn: func(ctx context.Context, id int64) (any, string, error) {
			report, err := s.bt.BacktestSummary(ctx, &backtest.BacktestTaskArgs{TaskID: id, Research: true})
			if err != nil {
				return nil, "", err
			}
			source, _ := report["result_source"].(string)
			return report["detail"], source, nil
		},
	}
}

// StartResearchBacktests attaches the existing persistent scheduler to a foreground CLI session.
func (s *Handlers) StartResearchBacktests() error {
	if err := s.RecoverTaskExecutions(); err != nil {
		return err
	}
	s.Sched.Start()
	return nil
}

func (s *Handlers) ResearchBarSource() research.BarSource { return wresearch.BarSource(s.Data) }
