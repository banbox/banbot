package optimize

import (
	"context"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/op"
	"github.com/banbox/banbot/web/workspace/report"
	"github.com/banbox/banbot/web/workspace/runcfg"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
)

// Mode is the task-center mode of optimizations.
const Mode = tasks.ModeOptimize

func invalid(msg string) error { return &sched.Fault{Kind: sched.ErrInvalid, Msg: msg} }

// Source says where an optimization request without inline configuration reads its configuration.
type Source struct {
	// Defaults are the configuration paths the server runs with.
	Defaults []string
	DataDir  string
	Env      config.EnvPolicy // ${VAR} policy of the configuration the request supplies
	// Expand resolves an editor path to its file.
	Expand func(string) (string, error)
}

// Spec loads the configuration the request names: its inline texts or paths, else the server defaults.
func (src Source) Spec(req Request) (*config.Spec, error) {
	paths := src.Defaults
	noDefault := false
	env := config.EnvExpandAll() // the server's own configuration files belong to its operator
	if len(req.Paths) != 0 || len(req.Configs) != 0 {
		paths = req.Paths
		if len(paths) == 0 {
			paths = config.OrderLayers(slices.Collect(maps.Keys(req.Configs)))
		}
		dir, resolved, err := runcfg.Prepare(src.Expand, req.Configs, paths)
		if err != nil {
			return nil, invalid(err.Error())
		}
		defer os.RemoveAll(dir)
		paths, noDefault, env = resolved, true, src.Env
	}
	spec, err := config.LoadSpec(&config.LoadOptions{Configs: paths, DataDir: src.DataDir, NoDefault: noDefault, Env: env}, false)
	if err != nil {
		return nil, invalid(err.Short())
	}
	return spec, nil
}

// Job loads the request's configuration and builds the job to enqueue.
func (src Source) Job(req Request) (sched.OptimizeJob, error) {
	if len(req.IdempotencyKey) > 128 { // checked before the config files are read
		return sched.OptimizeJob{}, invalid("idempotency key exceeds 128 bytes")
	}
	spec, err := src.Spec(req)
	if err != nil {
		return sched.OptimizeJob{}, err
	}
	return BuildJob(spec, req, runcfg.ValidateTimeSeries)
}

// ListPage lists optimization tasks newest first from the cursor.
func ListPage(ctx context.Context, qu *ormu.Queries, cursor string, limit int) (op.Page[Task], error) {
	maxID, err := op.ParseIntCursor(cursor)
	if err != nil {
		return op.Page[Task]{}, err
	}
	rows, findErr := qu.FindTasks(ctx, ormu.FindTasksParams{Mode: Mode, MaxID: maxID, Limit: int64(limit) + 1})
	if findErr != nil {
		return op.Page[Task]{}, findErr
	}
	views := make([]Task, 0, len(rows))
	for _, row := range rows {
		views = append(views, TaskView(row))
	}
	return op.NewPage(views, limit, func(last Task) string { return op.IntCursor(last.ID) }), nil
}

// ReadSnapshot reads the configuration snapshot stored with an optimization task.
func ReadSnapshot(dataDir string, task *ormu.Task) ([]byte, error) {
	if !tasks.ValidOptimizePath(task.Path) {
		return nil, invalid("invalid optimization task path")
	}
	return report.ReadSnapshot(dataDir, filepath.Join(Mode, task.Path, "config.yml"))
}
