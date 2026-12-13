package backtest

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

// RunBacktestArgs is the inline configuration of a backtest submission.
type RunBacktestArgs struct {
	Separate bool              `json:"separate,omitempty"`
	Configs  map[string]string `json:"configs" validate:"required"`
	Paths    []string          `json:"paths,omitempty"`
	DupMode  string            `json:"dupMode,omitempty"`
}

// SubmitBacktest queues a backtest of inline configuration; a non-nil submission makes it idempotent.
func (s *Handlers) SubmitBacktest(ctx context.Context, args *RunBacktestArgs, submission *devapi.McpSubmission) (*ormu.Task, error) {
	req := sched.BacktestRequest{Separate: args.Separate, Configs: args.Configs, Paths: args.Paths, DupMode: args.DupMode}
	if submission == nil {
		return s.Sched.SubmitBacktest(ctx, req, nil)
	}
	task, err := s.Sched.SubmitBacktest(ctx, req, submission.Sub)
	return task, devapi.McpSubmissionError(err)
}
