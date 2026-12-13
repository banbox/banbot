package common

import (
	"context"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/orm/ormu"
)

// cancelResearchTask cancels a queued or running backtest or optimization (mode "" permits both).
func (s *Core) CancelResearchTask(ctx context.Context, id int64, mode string) (*ormu.Task, error) {
	task, err := s.Sched.Cancel(ctx, id, mode)
	return task, devapi.FaultError(err)
}
