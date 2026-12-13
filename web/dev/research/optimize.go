package research

import (
	"context"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/dev/common"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/optimize"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/gofiber/fiber/v2"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
)

type (
	OptimizeRequest = optimize.Request
	OptimizeTask    = optimize.Task
	OptimizeResults = optimize.Results
	optimizeLaunch  = sched.OptimizeLaunch
)

func (s *Handlers) RegOptimizeAPI(api fiber.Router) {
	if s.Data != nil && s.Data.Storage != nil {
		s.Sched.StartOptimize()
	}
}

func optimizeID(raw string) (int64, error) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, fiber.NewError(fiber.StatusBadRequest, "positive task id is required")
	}
	return id, nil
}

func (s *Handlers) optimizeSpec(req OptimizeRequest) (*config.RunSpec, error) {
	paths := s.ConfigPaths
	noDefault := false
	if len(req.Paths) != 0 || len(req.Configs) != 0 {
		paths = req.Paths
		if len(paths) == 0 {
			paths = slices.Sorted(maps.Keys(req.Configs))
		}
		dir, resolved, err := runcfg.Prepare(s.ProjectPath, req.Configs, paths)
		if err != nil {
			return nil, fiber.NewError(fiber.StatusBadRequest, err.Error())
		}
		defer os.RemoveAll(dir)
		paths, noDefault = resolved, true
	}
	spec, err := config.LoadRunSpec(&config.CmdArgs{Configs: paths, DataDir: s.DataDir(), NoDefault: noDefault}, false)
	if err != nil {
		return nil, fiber.NewError(fiber.StatusBadRequest, err.Short())
	}
	return spec, nil
}

// SubmitOptimize supplies the same task ID to HTTP and in-process callers.
func (s *Handlers) SubmitOptimize(ctx context.Context, req OptimizeRequest) (int64, error) {
	if len(req.IdempotencyKey) > 128 { // checked before the config files are read
		return 0, common.FaultError(&sched.Fault{Kind: sched.ErrInvalid, Msg: "idempotency key exceeds 128 bytes"})
	}
	spec, err := s.optimizeSpec(req)
	if err != nil {
		return 0, err
	}
	job, err := optimize.BuildJob(spec, req, runcfg.ValidateTimeSeries)
	if err != nil {
		return 0, common.FaultError(err)
	}
	return s.Sched.EnqueueOptimize(ctx, job)
}

func (s *Handlers) listOptimizeTasks(ctx context.Context, in optListIn) (op.Page[OptimizeTask], error) {
	maxID, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return op.Page[OptimizeTask]{}, err
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return op.Page[OptimizeTask]{}, connErr
	}
	defer conn.Close()
	tasks, findErr := qu.FindTasks(ctx, ormu.FindTasksParams{Mode: common.OptimizeMode, MaxID: maxID, Limit: int64(in.Limit) + 1})
	if findErr != nil {
		return op.Page[OptimizeTask]{}, findErr
	}
	result := make([]OptimizeTask, 0, len(tasks))
	for _, task := range tasks {
		result = append(result, optimize.TaskView(task))
	}
	return op.NewPage(result, in.Limit, func(last OptimizeTask) string { return op.IntCursor(last.ID) }), nil
}

func (s *Handlers) GetOptimizeTask(ctx context.Context, id int64) (*ormu.Task, error) {
	task, err := s.Sched.OptimizeTask(ctx, id)
	return task, common.FaultError(err)
}

func (s *Handlers) OptimizeSnapshot(task *ormu.Task) ([]byte, error) {
	if !tasks.ValidOptimizePath(task.Path) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid optimization task path")
	}
	return report.ReadSnapshot(s.DataDir(), filepath.Join(common.OptimizeMode, task.Path, "config.yml"))
}

func (s *Handlers) GetOptimizeTrials(ctx context.Context, id int64) (*OptimizeResults, error) {
	return s.OptimizeTrials(ctx, id, false)
}

// OptimizeTrials reads the trials of an optimization; includeDrafts adds the draft payloads.
func (s *Handlers) OptimizeTrials(ctx context.Context, id int64, includeDrafts bool) (*OptimizeResults, error) {
	task, err := s.GetOptimizeTask(ctx, id)
	if err != nil {
		return nil, err
	}
	results, err := optimize.ReadResults(s.DataDir(), task, includeDrafts)
	return results, common.FaultError(err)
}

func (s *Handlers) getOptimizeDetailCore(ctx context.Context, id int64, trial string) (fiber.Map, error) {
	task, err := s.GetOptimizeTask(ctx, id)
	if err != nil {
		return nil, err
	}
	data, err := optimize.ReadDetail(s.DataDir(), task, trial)
	if err != nil {
		return nil, common.FaultError(err)
	}
	return fiber.Map{"data": data}, nil
}
