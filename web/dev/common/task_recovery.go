package common

import (
	"context"
	"database/sql"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

// taskExecution is the execution lease of one task; maintenance runners hold it until they finish.
type TaskExecution = sched.Lease

// insertMaintenanceTask inserts the task and acquires its execution lease before the transaction
// publishes the ID. MCP submissions also commit their idempotency record here.
func (s *Core) InsertMaintenanceTask(ctx context.Context, tx *sql.Tx, params ormu.AddTaskParams, commit func(int64) error) (*ormu.Task, *TaskExecution, error) {
	return s.Sched.InsertMaintenanceTask(ctx, tx, params, commit)
}
