package research

import (
	"context"
	"encoding/json"
	"github.com/banbox/banbot/web/workspace/devapi"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/optimize"
	"github.com/gofiber/fiber/v2"
)

func (s *Handlers) RegOptimizeAPI(api fiber.Router) {
	if s.Data != nil && s.Data.Storage != nil {
		s.Sched.StartOptimize()
	}
}

// SubmitOptimize supplies the same task ID to HTTP and in-process callers.
func (s *Handlers) SubmitOptimize(ctx context.Context, req optimize.Request) (int64, error) {
	job, err := optimize.Source{Defaults: s.ConfigPaths, DataDir: s.DataDir(), Env: s.RequestEnv, Expand: s.ProjectPath}.Job(req)
	if err != nil {
		return 0, devapi.FaultError(err)
	}
	return s.Sched.EnqueueOptimize(ctx, job)
}

func (s *Handlers) listOptimizeTasks(ctx context.Context, in op.PageIn) (op.Page[optimize.Task], error) {
	qu, conn, connErr := s.Conn()
	if connErr != nil {
		return op.Page[optimize.Task]{}, connErr
	}
	defer conn.Close()
	return optimize.ListPage(ctx, qu, in.Cursor, in.Limit)
}

func (s *Handlers) GetOptimizeTask(ctx context.Context, id int64) (*ormu.Task, error) {
	task, err := s.Sched.OptimizeTask(ctx, id)
	return task, devapi.FaultError(err)
}

func (s *Handlers) OptimizeSnapshot(task *ormu.Task) ([]byte, error) {
	raw, err := optimize.ReadSnapshot(s.DataDir(), task)
	if err != nil {
		return nil, devapi.FaultError(err)
	}
	// the stored snapshot holds no credential: drafts and deployments take them from the local configuration
	return s.Sched.WithSecrets(raw)
}

// OptimizeTrials reads the trials of an optimization; includeDrafts adds the draft payloads.
func (s *Handlers) OptimizeTrials(ctx context.Context, id int64, includeDrafts bool) (*optimize.Results, error) {
	task, err := s.GetOptimizeTask(ctx, id)
	if err != nil {
		return nil, err
	}
	results, err := optimize.ReadResults(s.DataDir(), task, includeDrafts)
	return results, devapi.FaultError(err)
}

// OptimizeDetail reads the stored detail of one trial.
func (s *Handlers) OptimizeDetail(ctx context.Context, id int64, trial string) (json.RawMessage, error) {
	task, err := s.GetOptimizeTask(ctx, id)
	if err != nil {
		return nil, err
	}
	data, err := optimize.ReadDetail(s.DataDir(), task, trial)
	return data, devapi.FaultError(err)
}
