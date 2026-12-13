package data

import (
	"context"
	"errors"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	wdata "github.com/banbox/banbot/web/workspace/data"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/gofiber/fiber/v2"
)

func (s *Handlers) MaintenanceTaskDetails(task *ormu.Task) *TaskCenterMaintenance {
	return tasks.MaintenanceOf(task)
}

func (s *Handlers) CanCancelMaintenanceTask(id int64) bool { return s.Sched.CanCancelMaintenance(id) }

func (s *Handlers) CancelMaintenanceTask(ctx context.Context, id int64, mode string) (*ormu.Task, error) {
	task, err := s.Sched.CancelMaintenance(ctx, id, mode)
	return task, devapi.FaultError(err)
}

type downloadTaskIn struct {
	ID int64 `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Download task ID"`
}

// DownloadTaskOp is the get_download_task operation: the status of one data download task.
func (s *Handlers) DownloadTaskOp() op.Op {
	return devapi.Bind(s, devapi.ReadMeta("get_download_task", "/download_task", "Read the status of one data download task"),
		func(ctx context.Context, in downloadTaskIn) (wdata.DownloadTaskOut, error) {
			task, err := s.McpTask(ctx, in.ID, &mcp.Source{}, false)
			if err != nil {
				var toolErr *mcp.ToolError
				if errors.As(err, &toolErr) && toolErr.Stage == "lookup" {
					return wdata.DownloadTaskOut{}, fiber.ErrNotFound
				}
				return wdata.DownloadTaskOut{}, err
			}
			if task.Mode != common.McpDownloadMode {
				return wdata.DownloadTaskOut{}, fiber.ErrNotFound
			}
			return wdata.NewDownloadTaskOut(task), nil
		})
}
