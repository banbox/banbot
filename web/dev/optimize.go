package dev

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/optimize"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/gofiber/fiber/v2"
)

const optimizeMode = tasks.ModeOptimize
const optimizeResultsDir = sched.ResultsDir

type (
	OptimizeRequest = optimize.Request
	OptimizeTask    = optimize.Task
	OptimizeResults = optimize.Results
	optimizeLaunch  = sched.OptimizeLaunch
)

func optimizeTrialValid(id string) bool { return optimize.ValidTrialID(id) }

func (s *DevServer) regOptimizeAPI(api fiber.Router) {
	if s.Data != nil && s.Data.Storage != nil {
		s.sched.StartOptimize()
	}
}

func optimizeID(raw string) (int64, error) {
	id, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || id <= 0 {
		return 0, fiber.NewError(fiber.StatusBadRequest, "positive task id is required")
	}
	return id, nil
}

func (s *DevServer) optimizeSpec(req OptimizeRequest) (*config.RunSpec, error) {
	paths := s.configPaths
	noDefault := false
	if len(req.Paths) != 0 || len(req.Configs) != 0 {
		paths = req.Paths
		if len(paths) == 0 {
			paths = slices.Sorted(maps.Keys(req.Configs))
		}
		dir, resolved, err := runcfg.Prepare(s.parsePath, req.Configs, paths)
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
func (s *DevServer) SubmitOptimize(ctx context.Context, req OptimizeRequest) (int64, error) {
	if len(req.IdempotencyKey) > 128 { // checked before the config files are read
		return 0, faultError(&sched.Fault{Kind: sched.ErrInvalid, Msg: "idempotency key exceeds 128 bytes"})
	}
	spec, err := s.optimizeSpec(req)
	if err != nil {
		return 0, err
	}
	job, err := optimize.BuildJob(spec, req, runcfg.ValidateTimeSeries)
	if err != nil {
		return 0, faultError(err)
	}
	return s.sched.EnqueueOptimize(ctx, job)
}

func (s *DevServer) listOptimizeTasks(ctx context.Context, in optListIn) (op.Page[OptimizeTask], error) {
	maxID, err := op.ParseIntCursor(in.Cursor)
	if err != nil {
		return op.Page[OptimizeTask]{}, err
	}
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return op.Page[OptimizeTask]{}, connErr
	}
	defer conn.Close()
	tasks, findErr := qu.FindTasks(ctx, ormu.FindTasksParams{Mode: optimizeMode, MaxID: maxID, Limit: int64(in.Limit) + 1})
	if findErr != nil {
		return op.Page[OptimizeTask]{}, findErr
	}
	result := make([]OptimizeTask, 0, len(tasks))
	for _, task := range tasks {
		result = append(result, optimize.TaskView(task))
	}
	return op.NewPage(result, in.Limit, func(last OptimizeTask) string { return op.IntCursor(last.ID) }), nil
}

func (s *DevServer) getOptimizeTask(ctx context.Context, id int64) (*ormu.Task, error) {
	task, err := s.sched.OptimizeTask(ctx, id)
	return task, faultError(err)
}

func optimizeRealDir(dir string) error { return faultError(sched.RealDir(dir)) }

func (s *DevServer) optimizeDir(task *ormu.Task) (string, error) {
	dir, err := sched.OptimizeDir(s.DataDir(), task)
	return dir, faultError(err)
}

func (s *DevServer) optimizeSnapshot(task *ormu.Task) ([]byte, error) {
	if !tasks.ValidOptimizePath(task.Path) {
		return nil, fiber.NewError(fiber.StatusBadRequest, "invalid optimization task path")
	}
	return report.ReadSnapshot(s.DataDir(), filepath.Join(optimizeMode, task.Path, "config.yml"))
}

func (s *DevServer) GetOptimizeTrials(ctx context.Context, id int64) (*OptimizeResults, error) {
	return s.getOptimizeTrials(ctx, id, false)
}

func (s *DevServer) getOptimizeTrials(ctx context.Context, id int64, includeDrafts bool) (*OptimizeResults, error) {
	task, err := s.getOptimizeTask(ctx, id)
	if err != nil {
		return nil, err
	}
	results, err := optimize.ReadResults(s.DataDir(), task, includeDrafts)
	return results, faultError(err)
}

func (s *DevServer) getOptimizeDetailCore(ctx context.Context, id int64, trial string) (fiber.Map, error) {
	task, err := s.getOptimizeTask(ctx, id)
	if err != nil {
		return nil, err
	}
	data, err := optimize.ReadDetail(s.DataDir(), task, trial)
	if err != nil {
		return nil, faultError(err)
	}
	return fiber.Map{"data": data}, nil
}
