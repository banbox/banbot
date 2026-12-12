package dev

import (
	"context"

	"github.com/banbox/banbot/orm/ormu"
)

// cancelResearchTask cancels a queued or running backtest or optimization (mode "" permits both).
func (s *DevServer) cancelResearchTask(ctx context.Context, id int64, mode string) (*ormu.Task, error) {
	task, err := s.sched.Cancel(ctx, id, mode)
	return task, faultError(err)
}
