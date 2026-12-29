// Package research serves the developer Web research domain: optimization runs and trials, drafts, the
// research workflow, the factor research service and the matching MCP tools.
package research

import (
	"context"

	"go.uber.org/zap"

	"github.com/banbox/banbot/web/workspace/btops"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/research"
	"github.com/banbox/banbot/web/dev/backtest"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	wresearch "github.com/banbox/banbot/web/workspace/research"
)

// Handlers serves the research domain over the shared core and the backtest domain.
type Handlers struct {
	*common.Core
	bt             *backtest.Handlers
	factorResearch wresearch.FactorService
	researchRoot   string
}

// New binds the research domain.
func New(c *common.Core, bt *backtest.Handlers) *Handlers {
	return &Handlers{Core: c, bt: bt}
}

// EnableFactorResearch switches the factor research jobs of the Web UI on.
func (s *Handlers) EnableFactorResearch() { s.factorResearch.Enabled = true }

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
			submission, err := devapi.NewMCPSubmission("backtest", key, payload)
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
			report, err := s.bt.Report.Detail(ctx, btops.DetailArgs{TaskID: id, Research: true})
			return report["detail"], wresearch.ResultSource(report), err
		},
	}
}

// StartResearchBacktests attaches the existing persistent scheduler to a foreground CLI session.
func (s *Handlers) StartResearchBacktests() error {
	if err := s.RecoverTaskExecutions(); err != nil {
		return err
	}
	if err := s.Sched.ScrubStoredSecrets(); err != nil {
		s.Logger().Warn("remove credentials from stored task configurations", zap.Error(err))
	}
	s.Sched.Start()
	return nil
}

func (s *Handlers) ResearchBarSource() research.BarSource { return wresearch.BarSource(s.Data) }

func (s *Handlers) RegisterResearchWorkflow(registry *mcp.Registry) {
	op.MCP(registry, wresearch.WorkflowOps(wresearch.Host{Workflow: s.researchWorkflow, Fail: devapi.WorkspaceError})...)
}
