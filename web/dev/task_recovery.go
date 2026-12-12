package dev

import (
	"context"
	"database/sql"

	"github.com/banbox/banbot/orm/ormu"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

const btStatusInterrupted = tasks.StatusInterrupted

// taskExecution is the execution lease of one task; maintenance runners hold it until they finish.
type taskExecution = sched.Lease

// insertMaintenanceTask inserts the task and acquires its execution lease before the transaction
// publishes the ID. MCP submissions also commit their idempotency record here.
func (s *DevServer) insertMaintenanceTask(ctx context.Context, tx *sql.Tx, params ormu.AddTaskParams, commit func(int64) error) (*ormu.Task, *taskExecution, error) {
	return s.sched.InsertMaintenanceTask(ctx, tx, params, commit)
}

// RecoverTaskExecutions runs before HTTP or stdio accepts requests: it migrates legacy task rows and
// marks running rows whose executor vanished as interrupted.
func (s *DevServer) RecoverTaskExecutions() error {
	if s.setupOnly || s.DataDir() == "" {
		return nil
	}
	return s.sched.Recover()
}
