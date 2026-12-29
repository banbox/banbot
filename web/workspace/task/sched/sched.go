// Package sched runs the developer workspace tasks that are executed as child processes of the web
// server: the backtest queue, the optimization dispatcher, task cancellation and the recovery of
// rows whose executor vanished. It knows the task table and the process model, not HTTP or MCP:
// callers pass explicit Deps and map the returned Fault kinds to their transport.
package sched

import (
	"context"
	"errors"

	"os/exec"
	"sync"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/internal/goroutine"
	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
	"github.com/banbox/banexg/errs"
	"go.uber.org/zap"
)

const (
	// MaxBacktests bounds the concurrent child processes of the scheduler (backtests plus optimizations).
	MaxBacktests = 3
	// CancelGrace is how long a cancelled backtest may take to stop after an interrupt before it is killed.
	CancelGrace = 3 * time.Second
	// ProgressWriteInterval throttles the progress column writes of one running task.
	ProgressWriteInterval = 5 * time.Second
	queueSize             = 100
)

// Deps are the collaborators of a Scheduler.
type Deps struct {
	// Ctx bounds every background goroutine; cancelling it stops the scheduler.
	Ctx context.Context
	// Wg tracks the background goroutines so the owner can wait for them.
	Wg *sync.WaitGroup
	// Conn opens the task database; the caller closes the returned connection.
	Conn func() (*ormu.Queries, *sqlitex.TrackedDB, *errs.Error)
	// Log returns the logger.
	Log func() *zap.Logger
	// DataDir, StrategyDir and BacktestDir return the workspace directories handed to child processes.
	DataDir, StrategyDir, BacktestDir func() string
	// PrepareConfigs snapshots inline editor config files into a temp directory (the caller removes it).
	PrepareConfigs func(configs map[string]string, paths []string) (dir string, files []string, err error)
	// LoadSpec loads and preflights config files into a run spec, its summary config and effective YAML.
	LoadSpec func(paths []string) (*config.Spec, *config.Config, []byte, error)
	// Progress publishes the progress (0..1) of a backtest to connected clients.
	Progress func(taskID int64, progress float64)
	// Collect reads the finished report of a backtest task directory below the backtest root.
	Collect func(backtestRoot, relPath string) (*ormu.Task, error)
	// Annotate decorates the info text of a finished backtest with batch metadata of its row.
	Annotate func(row *ormu.Task, info string) string
	// Stamp adds the run duration and binary version to the info text of a successful backtest.
	Stamp func(info string, elapsed time.Duration) string
	// LocalConfig is the effective local configuration, the source of the credentials stored task configurations
	// omit (nil: none).
	LocalConfig func() ([]byte, error)
	// Executor runs backtests inside the server process; nil (the default) runs one child process per backtest.
	Executor Executor
}

// Scheduler owns the queue and the table of running child processes.
type Scheduler struct {
	deps    Deps
	mu      sync.Mutex
	running map[int64]*exec.Cmd
	cache   map[int64]*progressCache
	cancels map[int64]context.CancelFunc
	held    map[int64]*Lease // execution leases of the rows waiting in this process's queue
	secrets map[int64][]byte // submitted configurations with credentials, kept in memory only
	queue   chan *ormu.Task
	maint   maintenanceHost
}

type progressCache struct {
	lastWrite time.Time
	forceKill *time.Timer
}

// New creates a Scheduler. Start must be called to dispatch queued backtests.
func New(deps Deps) *Scheduler {
	return &Scheduler{deps: deps, running: map[int64]*exec.Cmd{}, cache: map[int64]*progressCache{}, cancels: map[int64]context.CancelFunc{},
		held: map[int64]*Lease{}, secrets: map[int64][]byte{}, queue: make(chan *ormu.Task, queueSize)}
}

// Queue is the channel of backtest rows waiting for a slot.
func (s *Scheduler) Queue() chan *ormu.Task { return s.queue }

// Enqueue offers a stored backtest row to the scheduler. The row's execution lease is held while it
// waits, so another process sharing the data directory cannot take it over; a row whose lease is
// already held belongs to that owner and is not queued again. It returns false when the server
// is shutting down before the row could be queued; the row stays queued in the database and is
// picked up by a later run.
func (s *Scheduler) Enqueue(task *ormu.Task) bool {
	lease, err := s.Acquire(task.ID)
	if errors.Is(err, ErrExecuting) {
		return true
	}
	if err != nil {
		// The dispatcher takes the lease again before running and reports a persistent failure.
		s.logger().Warn("lock queued backtest", zap.Int64("task_id", task.ID), zap.Error(err))
	}
	return s.push(task, lease)
}

// push sends a row to the dispatcher together with the lease (nil: none) that marks it as ours.
func (s *Scheduler) push(task *ormu.Task, lease *Lease) bool {
	if lease != nil {
		s.mu.Lock()
		s.held[task.ID] = lease
		s.mu.Unlock()
	}
	select {
	case <-s.deps.Ctx.Done():
		s.release(task.ID)
		return false
	case s.queue <- task:
		return true
	}
}

// takeHeld removes and returns the queue lease of a task, or nil.
func (s *Scheduler) takeHeld(id int64) *Lease {
	s.mu.Lock()
	defer s.mu.Unlock()
	lease := s.held[id]
	delete(s.held, id)
	return lease
}

func (s *Scheduler) release(id int64) {
	if lease := s.takeHeld(id); lease != nil {
		lease.Close()
	}
}

func (s *Scheduler) releaseAll() {
	s.mu.Lock()
	held := s.held
	s.held = map[int64]*Lease{}
	s.mu.Unlock()
	for _, lease := range held {
		lease.Close()
	}
}

// Lock and Unlock guard the table of running tasks; callers that read-modify-write task rows hold
// the lock so cancellation, dispatch and completion observe one state.
func (s *Scheduler) Lock()   { s.mu.Lock() }
func (s *Scheduler) Unlock() { s.mu.Unlock() }

// Running counts the claimed slots. The caller holds the lock.
func (s *Scheduler) Running() int { return len(s.running) }

func (s *Scheduler) logger() *zap.Logger { return s.deps.Log() }

// CanCancel reports whether the row can be cancelled on this server: queued, or running here. The
// caller holds the lock so the same state check governs discovery and cancellation.
func (s *Scheduler) CanCancel(task *ormu.Task) bool {
	_, owned := s.running[task.ID]
	return task.Status == ormu.BtStatusInit || (task.Status == ormu.BtStatusRunning && owned)
}

// CanCancelLocked is CanCancel for callers that do not hold the lock.
func (s *Scheduler) CanCancelLocked(task *ormu.Task) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.CanCancel(task)
}

// Acquire takes the execution lease of a task below the workspace data directory.
func (s *Scheduler) Acquire(id int64) (*Lease, error) { return Acquire(s.deps.DataDir(), id) }

// Start dispatches queued backtests until the context ends, at most MaxBacktests at a time.
func (s *Scheduler) Start() {
	s.deps.Wg.Add(1)
	goroutine.Detached("sched.Scheduler.Start", func() {
		defer s.deps.Wg.Done()
		defer s.releaseAll()
		for {
			var task *ormu.Task
			select {
			case <-s.deps.Ctx.Done():
				return
			case task = <-s.queue:
			}
			if !s.waitSlot() {
				return
			}
			// Only rows still waiting are started.
			if task.Status != int64(ormu.BtStatusInit) {
				s.release(task.ID)
				continue
			}
			s.mu.Lock()
			_, exist := s.running[task.ID]
			if !exist {
				s.running[task.ID] = nil
			}
			s.mu.Unlock()
			if exist {
				continue
			}
			s.deps.Wg.Add(1)
			goroutine.Detached("sched.Scheduler.Start#2", func() { s.execute(task) })
		}
	})
}

// waitSlot blocks until a slot is free; false means the context ended. The retry stays inside the
// owned scheduler so Stop can cancel it.
func (s *Scheduler) waitSlot() bool {
	for {
		s.mu.Lock()
		free := len(s.running) < MaxBacktests
		s.mu.Unlock()
		if free {
			return true
		}
		timer := time.NewTimer(500 * time.Millisecond)
		select {
		case <-s.deps.Ctx.Done():
			timer.Stop()
			return false
		case <-timer.C:
		}
	}
}
