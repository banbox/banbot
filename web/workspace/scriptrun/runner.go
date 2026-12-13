package scriptrun

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"

	"strings"
	"sync"
	"time"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/web/workspace/fail"
	tasks "github.com/banbox/banbot/web/workspace/task"
	"github.com/banbox/banbot/web/workspace/task/sched"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

const (
	// Mode is the task-center mode of script runs.
	Mode = tasks.ModeScript
	// Timeout bounds one run.
	Timeout = 5 * time.Minute
	// Parallel bounds the runs executing at once in one Runner.
	Parallel = 4
)

// Deps are the collaborators of a Runner.
type Deps struct {
	// Parent returns the context bounding the runs; nil means no bound.
	Parent  func() context.Context
	DataDir func() string
	Conn    func() (*ormu.Queries, *sqlitex.TrackedDB, *errs.Error)
	Log     func() *zap.Logger
	// Admit registers a run with the owner (refusing while it stops); the returned func ends it.
	Admit func() (done func(), err error)
	// Insert stores the task row and acquires its execution lease before commit publishes the ID.
	Insert func(ctx context.Context, tx *sql.Tx, p ormu.AddTaskParams, commit func(int64) error) (*ormu.Task, *sched.Lease, error)
	// Providers builds the default read-only providers; maxRows is the total data row budget.
	Providers func(maxRows int) script.Providers
}

// Request is one task-tier script run.
type Request struct {
	Key     string // idempotency key (required)
	Program *script.Program
	Params  map[string]any
	Input   map[string]any
	AsOfMS  int64 // required: logical clock and PIT bound
	Seed    int64
	Granted []script.Capability // default: data.read, query
	// Providers optionally overrides the default read-only providers.
	Providers func(ctx context.Context) script.Providers
	MaxRows   int // total data rows budget (0: hosts default)
}

// Runner queues, executes and cancels script runs of one server.
type Runner struct {
	deps  Deps
	slots chan struct{}
	runs  sync.Map // task ID -> context.CancelFunc of runs executing in this process
}

// NewRunner creates a Runner.
func NewRunner(deps Deps) *Runner { return &Runner{deps: deps, slots: make(chan struct{}, Parallel)} }

func fault(kind error, msg string) error { return &sched.Fault{Kind: kind, Msg: msg} }

func (r *Runner) admit() (func(), error) {
	done, err := r.deps.Admit()
	if err != nil {
		return nil, err
	}
	select {
	case r.slots <- struct{}{}:
		return func() { <-r.slots; done() }, nil
	default:
		done()
		return nil, fault(sched.ErrBusy, "too many script tasks are running")
	}
}

// Submit queues a run as a task-center task; a repeated key returns the first run.
func (r *Runner) Submit(ctx context.Context, req Request) (*View, error) {
	prog := req.Program
	switch {
	case prog == nil:
		return nil, fault(sched.ErrInvalid, "script program is required")
	case prog.Meta.Slot != script.SlotResearch && prog.Meta.Slot != script.SlotUI:
		return nil, fault(sched.ErrInvalid, "script_run only runs research or ui scripts")
	case req.AsOfMS <= 0:
		return nil, fault(sched.ErrInvalid, "asof_ms is required")
	case strings.TrimSpace(req.Key) == "" || len(req.Key) > 128:
		return nil, fault(sched.ErrInvalid, "idempotency_key: expected a nonempty key of at most 128 bytes")
	case r.deps.DataDir() == "":
		return nil, fault(sched.ErrUnavailable, "dev server data directory is required")
	}
	granted := req.Granted
	if len(granted) == 0 {
		granted = []script.Capability{script.CapDataRead, script.CapQuery}
	}
	info := Info{Name: prog.Meta.Name, Slot: prog.Meta.Slot, Hash: prog.Hash, AsOfMS: req.AsOfMS,
		Seed: req.Seed, Params: req.Params, Granted: granted, Stage: "running"}
	reproduce, err := json.Marshal(struct { // the idempotency digest must not include time
		Info
		Input map[string]any `json:"input,omitempty"`
	}{info, req.Input})
	if err != nil {
		return nil, fault(sched.ErrInvalid, "params and input must be JSON serializable")
	}
	info.UpdatedAt = btime.UTCStamp()
	sub := tasks.NewSubmission(Mode, req.Key, reproduce)
	_, conn, openErr := r.deps.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	tx, err := sub.Begin(ctx, conn.DB)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	existing, err := sub.Lookup(ctx, tx)
	if err != nil {
		return nil, err
	}
	if existing != nil {
		view := ViewOf(existing)
		return &view, nil
	}
	release, err := r.admit()
	if err != nil {
		return nil, err
	}
	started := false
	defer func() {
		if !started {
			release()
		}
	}()
	infoRaw, _ := json.Marshal(info)
	task, lease, err := r.deps.Insert(ctx, tx, ormu.AddTaskParams{
		Mode: Mode, Status: ormu.BtStatusRunning, CreateAt: info.UpdatedAt, StartAt: info.UpdatedAt,
		Strats: prog.Meta.Name, Args: string(reproduce), Config: prog.Source, Info: string(infoRaw),
	}, func(id int64) error { return sub.Finish(ctx, tx, id) })
	if err != nil {
		return nil, err
	}
	started = true
	parent := context.Background()
	if r.deps.Parent != nil {
		parent = r.deps.Parent()
	}
	runCtx, cancel := context.WithTimeout(parent, Timeout)
	r.runs.Store(task.ID, cancel)
	goroutine.Go(ctx, "scriptrun.Runner.Submit", func() {
		defer release()
		defer lease.Close()
		defer r.runs.Delete(task.ID)
		defer cancel()
		r.execute(runCtx, task, info, req)
	})
	view := ViewOf(task)
	return &view, nil
}

func (r *Runner) execute(ctx context.Context, task *ormu.Task, info Info, req Request) {
	providers := r.deps.Providers(req.MaxRows)
	if req.Providers != nil {
		providers = req.Providers(ctx)
	}
	began := time.Now()
	res, err := req.Program.Call(ctx, script.CallInput{
		Slot: req.Program.Meta.Slot, Input: req.Input, Params: req.Params, AsOfMS: req.AsOfMS, Seed: req.Seed,
		Timeout: Timeout, Providers: providers, Granted: info.Granted,
	}, true) // artifacts only: effects are captured, never dispatched
	info.DurationMS = time.Since(began).Milliseconds()
	status, progress := int64(ormu.BtStatusDone), 1.0
	dataDir := r.deps.DataDir()
	switch {
	case err != nil:
		status, progress = ormu.BtStatusFail, 0
		info.Stage, info.Error = "failed", runError(ctx, err)
	default:
		raw, jerr := json.Marshal(res)
		if jerr == nil && len(raw) > MaxBytes {
			jerr = fmt.Errorf("result is %d bytes, above the %d byte limit", len(raw), MaxBytes)
		}
		if jerr == nil {
			jerr = WriteResult(dataDir, task.ID, raw)
		}
		if jerr != nil {
			status, progress = ormu.BtStatusFail, 0
			info.Stage = "failed"
			info.Error = &script.ScriptError{Kind: "limit", Message: tasks.SafeText(fail.Bounded(jerr.Error())),
				Hint: "缩小结果（少返回行/列）后重跑"}
			break
		}
		info.Stage, info.Bytes = "done", len(raw)
		_, info.Rows = SplitOutput(res.Output)
	}
	info.UpdatedAt = btime.UTCStamp()
	raw, _ := json.Marshal(info)
	var saveErr error
	if _, conn, openErr := r.deps.Conn(); openErr != nil {
		saveErr = errors.New(openErr.Error())
	} else {
		defer conn.Close()
		saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
		defer cancel()
		var out sql.Result
		out, saveErr = conn.ExecContext(saveCtx, `UPDATE task SET status=?, progress=?, info=?, stop_at=? WHERE id=? AND mode=? AND status=?`,
			status, progress, string(raw), info.UpdatedAt, task.ID, Mode, ormu.BtStatusRunning)
		if saveErr == nil {
			if n, _ := out.RowsAffected(); n == 0 {
				// Cancelled (or recovered) while running: the artifact is not owned by a done task.
				RemoveResult(dataDir, task.ID)
			}
		}
	}
	if saveErr != nil {
		r.deps.Log().Error("save script task", zap.Int64("task_id", task.ID), zap.Error(saveErr))
	}
}

func runError(ctx context.Context, err error) *script.ScriptError {
	var se *script.ScriptError
	switch {
	case errors.As(err, &se):
		cp := *se
		cp.Message = tasks.SafeText(fail.Bounded(cp.Message))
		return &cp
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(ctx.Err(), context.DeadlineExceeded):
		return &script.ScriptError{Kind: "timeout", Message: "script task timed out", Hint: "缩小数据范围或拆分任务"}
	case errors.Is(err, context.Canceled):
		return &script.ScriptError{Kind: "runtime", Message: "script task was cancelled"}
	}
	return &script.ScriptError{Kind: "runtime", Message: tasks.SafeText(fail.Bounded(err.Error()))}
}

// Task loads the stored row of a script run.
func (r *Runner) Task(ctx context.Context, id int64) (*ormu.Task, error) {
	if id <= 0 {
		return nil, fault(sched.ErrInvalid, "invalid task ID")
	}
	q, conn, openErr := r.deps.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	task, err := q.GetTask(ctx, id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && task.Mode != Mode) {
		return nil, fault(sched.ErrNotFound, "script task not found")
	}
	return task, err
}

// Status returns the task status and reproduction summary.
func (r *Runner) Status(ctx context.Context, id int64) (*View, error) {
	task, err := r.Task(ctx, id)
	if err != nil {
		return nil, err
	}
	view := ViewOf(task)
	return &view, nil
}

// CanCancel reports whether run id executes in this process.
func (r *Runner) CanCancel(id int64) bool {
	_, ok := r.runs.Load(id)
	return ok
}

// Cancel cancels a run executing in this process; the interpreter is interrupted through the run context.
func (r *Runner) Cancel(ctx context.Context, id int64) (*View, error) {
	task, err := r.Task(ctx, id)
	if err != nil {
		return nil, err
	}
	if task.Status == tasks.StatusCancelled {
		view := ViewOf(task)
		return &view, nil
	}
	cancel, ok := r.runs.Load(id)
	if task.Status != ormu.BtStatusRunning || !ok {
		return nil, fault(sched.ErrConflict, "script task is not running on this server")
	}
	info := ViewOf(task).Info
	info.Stage, info.UpdatedAt = "cancelled", btime.UTCStamp()
	raw, _ := json.Marshal(info)
	_, conn, openErr := r.deps.Conn()
	if openErr != nil {
		return nil, openErr
	}
	defer conn.Close()
	res, err := conn.ExecContext(ctx, `UPDATE task SET status=?, info=?, stop_at=? WHERE id=? AND mode=? AND status=?`,
		tasks.StatusCancelled, string(raw), info.UpdatedAt, id, Mode, ormu.BtStatusRunning)
	if err != nil {
		return nil, err
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return nil, fault(sched.ErrConflict, "script task status changed")
	}
	cancel.(context.CancelFunc)()
	task.Status, task.Info = tasks.StatusCancelled, string(raw)
	view := ViewOf(task)
	return &view, nil
}

// Result serves a finished run in cursor pages of its rows (see ReadPage).
func (r *Runner) Result(ctx context.Context, id int64, offset, limit int) (*Page, error) {
	task, err := r.Task(ctx, id)
	if err != nil {
		return nil, err
	}
	return ReadPage(r.deps.DataDir(), task, offset, limit)
}
