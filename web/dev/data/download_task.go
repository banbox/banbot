package data

import (
	"context"
	"errors"

	exgvenue "github.com/banbox/banbot/exg/venue"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/mcp"
	"github.com/banbox/banbot/web/op"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/gofiber/fiber/v2"
)

type TaskCenterMaintenance = tasks.Maintenance

func isMaintenanceMode(mode string) bool { return tasks.IsMaintenanceMode(mode) }

func maintenanceTaskParams(args *DataToolsArgs) (ormu.AddTaskParams, *TaskCenterMaintenance) {
	switch args.Action {
	case "import", "download":
	default:
		return ormu.AddTaskParams{}, nil
	}
	return tasks.NewMaintenance(tasks.MaintenanceSpec{Import: args.Action == "import", Market: args.Market,
		Venue: exgvenue.VenueID(args.Exg), Folder: args.Folder, Pairs: args.Pairs, Periods: args.Periods,
		StartMS: args.StartMs, EndMS: args.EndMs})
}

func (s *Handlers) MaintenanceTaskDetails(task *ormu.Task) *TaskCenterMaintenance {
	return tasks.MaintenanceOf(task)
}

func (s *Handlers) trackMaintenanceTask(task *ormu.Task, details *TaskCenterMaintenance, cancel context.CancelFunc) *sched.MaintenanceRun {
	return s.Sched.TrackMaintenance(task, details, cancel)
}

func (s *Handlers) CanCancelMaintenanceTask(id int64) bool { return s.Sched.CanCancelMaintenance(id) }

func (s *Handlers) CancelMaintenanceTask(ctx context.Context, id int64, mode string) (*ormu.Task, error) {
	task, err := s.Sched.CancelMaintenance(ctx, id, mode)
	return task, common.FaultError(err)
}

type downloadTaskIn struct {
	ID int64 `json:"id" query:"id" validate:"required,gt=0" jsonschema:"Download task ID"`
}

type downloadTaskOut struct {
	ID          int64                  `json:"id"`
	Status      int64                  `json:"status"`
	Progress    float64                `json:"progress"`
	Pairs       string                 `json:"pairs"`
	Periods     string                 `json:"periods"`
	CreateAt    int64                  `json:"createAt"`
	StartAt     int64                  `json:"startAt"`
	StopAt      int64                  `json:"stopAt"`
	Maintenance *TaskCenterMaintenance `json:"maintenance"`
}

func (s *Handlers) getDownloadTask(ctx context.Context, in downloadTaskIn) (downloadTaskOut, error) {
	task, err := s.McpTask(ctx, in.ID, &mcp.Source{}, false)
	if err != nil {
		var toolErr *mcp.ToolError
		if errors.As(err, &toolErr) && toolErr.Stage == "lookup" {
			return downloadTaskOut{}, fiber.ErrNotFound
		}
		return downloadTaskOut{}, err
	}
	if task.Mode != common.McpDownloadMode {
		return downloadTaskOut{}, fiber.ErrNotFound
	}
	return downloadTaskOut{ID: task.ID, Status: task.Status, Progress: task.Progress, Pairs: task.Pairs, Periods: task.Periods,
		CreateAt: task.CreateAt, StartAt: task.StartAt, StopAt: task.StopAt, Maintenance: s.MaintenanceTaskDetails(task)}, nil
}

// DownloadTaskOp is the get_download_task operation: the status of one data download task.
func (s *Handlers) DownloadTaskOp() op.Op {
	return common.Bind(s, common.ReadMeta("get_download_task", "/download_task", "Read the status of one data download task"), s.getDownloadTask)
}
