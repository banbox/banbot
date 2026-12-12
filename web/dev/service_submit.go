package dev

import (
	"context"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

type runBacktestArgs struct {
	Separate bool              `json:"separate,omitempty"`
	Configs  map[string]string `json:"configs" validate:"required"`
	Paths    []string          `json:"paths,omitempty"`
	DupMode  string            `json:"dupMode,omitempty"`
}

// submitBacktest queues a backtest of inline configuration; a non-nil submission makes it idempotent.
func (s *DevServer) submitBacktest(ctx context.Context, args *runBacktestArgs, submission *mcpSubmission) (*ormu.Task, error) {
	req := sched.BacktestRequest{Separate: args.Separate, Configs: args.Configs, Paths: args.Paths, DupMode: args.DupMode}
	if submission == nil {
		return s.sched.SubmitBacktest(ctx, req, nil)
	}
	task, err := s.sched.SubmitBacktest(ctx, req, submission.sub)
	return task, mcpSubmissionError(err)
}
