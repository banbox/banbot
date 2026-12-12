package ormu

import (
	"context"
)

type Querier interface {
	AddTask(ctx context.Context, arg AddTaskParams) (*Task, error)
	DelTasks(ctx context.Context, ids []int64) error
	GetTask(ctx context.Context, id int64) (*Task, error)
	GetTaskOptions(ctx context.Context) ([]*GetTaskOptionsRow, error)
	SetTaskNote(ctx context.Context, arg SetTaskNoteParams) error
	SetTaskPath(ctx context.Context, arg SetTaskPathParams) error
	UpdateTask(ctx context.Context, arg UpdateTaskParams) error
}

var _ Querier = (*Queries)(nil)
