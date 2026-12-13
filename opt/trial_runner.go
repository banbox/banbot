package opt

import (
	"fmt"
	"runtime"
	"sync"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banexg/errs"
)

// BaseOpener opens the base runtime of a trial run for a snapshot: a runtime whose markets are synced and that
// can be forked (biz.RuntimeDeps.Forker). The returned function shuts it down.
type BaseOpener func(snapshot *config.Snapshot) (*biz.RuntimeDeps, func(), *errs.Error)

// TrialRunnerOptions tune a TrialRunner.
type TrialRunnerOptions struct {
	// Parallel is the number of trials evaluated at the same time (<= 0: DefaultParallel).
	Parallel int
	// CacheBytes is the byte budget of the shared history cache (0: the default budget, < 0: no cache).
	CacheBytes int64
}

// DefaultParallel is the default number of trials evaluated at the same time: the CPU count, at most 8.
func DefaultParallel() int { return min(runtime.NumCPU(), 8) }

// SharedBacktestContext is what all trials of one run share, built once by TrialRunner.Prepare: the base runtime
// (synced markets, venue sessions, catalog, storage, leverage brackets; forked once per trial) and the read-only
// history window cache. It is immutable after Prepare; every trial owns its fork.
type SharedBacktestContext struct {
	snapshot  *config.Snapshot
	base      *biz.RuntimeDeps
	cache     *data.BarWindowCache
	closeBase func()
}

// Cache is the shared history window cache (nil when disabled).
func (c *SharedBacktestContext) Cache() *data.BarWindowCache { return c.cache }

// TrialRunner evaluates back-tests for hyper optimization and research. A shared runner (NewSharedTrialRunner)
// prepares one SharedBacktestContext and forks it for every trial: no trial rebuilds markets, catalog or venue
// sessions, and all trials read bars through one cache. A plain runner (NewTrialRunner) builds a whole runtime per
// run with its factory and shares nothing; it serves tests and callers that bring their own runtime.
//
// A TrialRunner is safe for concurrent Backtest calls.
type TrialRunner struct {
	factory  BacktestFactory
	open     BaseOpener
	options  TrialRunnerOptions
	mu       sync.Mutex
	shared   *SharedBacktestContext
	prepared bool
}

// NewTrialRunner wraps a factory that builds one isolated runtime per run.
func NewTrialRunner(factory BacktestFactory, parallel int) *TrialRunner {
	return &TrialRunner{factory: factory, options: TrialRunnerOptions{Parallel: max(parallel, 1)}}
}

// NewSharedTrialRunner creates a runner that forks one base runtime for every run.
func NewSharedTrialRunner(open BaseOpener, options TrialRunnerOptions) *TrialRunner {
	if options.Parallel <= 0 {
		options.Parallel = DefaultParallel()
	}
	return &TrialRunner{open: open, options: options}
}

// Parallel is the number of trials evaluated at the same time.
func (r *TrialRunner) Parallel() int {
	if r == nil || r.options.Parallel <= 0 {
		return 1
	}
	return r.options.Parallel
}

// Prepare builds the shared context for the snapshot (the base runtime and the cache) and downloads the history
// the run needs. The download is the runtime data plan: the jobs of the configured policies are built exactly as a
// run builds them (pair selection, strategy jobs, warm-up windows, the refresh schedule of dynamic pair lists) with
// downloads allowed and nothing is replayed. Prepare runs once; later calls return the same context.
func (r *TrialRunner) Prepare(snapshot *config.Snapshot) (*SharedBacktestContext, *errs.Error) {
	if r == nil {
		return nil, errs.NewMsg(core.ErrRunTime, "trial runner is required")
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.prepared {
		return r.shared, nil
	}
	if err := r.openSharedLocked(snapshot); err != nil {
		return nil, err
	}
	if err := r.prepareDataLocked(snapshot); err != nil {
		r.closeLocked()
		return nil, err
	}
	r.prepared = true
	return r.shared, nil
}

func (r *TrialRunner) openSharedLocked(snapshot *config.Snapshot) *errs.Error {
	if r.open == nil || r.shared != nil {
		return nil
	}
	if snapshot == nil || snapshot.View() == nil {
		return errs.NewMsg(core.ErrBadConfig, "trial runner requires a runtime snapshot")
	}
	base, closeBase, err := r.open(snapshot.Clone())
	if err != nil {
		return err
	}
	if base == nil || base.Forker == nil {
		if closeBase != nil {
			closeBase()
		}
		return errs.NewMsg(core.ErrRunTime, "trial base runtime cannot be forked")
	}
	shared := &SharedBacktestContext{snapshot: snapshot, base: base, closeBase: closeBase}
	if r.options.CacheBytes >= 0 {
		shared.cache = data.NewBarWindowCache(r.options.CacheBytes)
	}
	r.shared = shared
	return nil
}

func (r *TrialRunner) prepareDataLocked(snapshot *config.Snapshot) *errs.Error {
	bt, cleanup, err := r.backtestLocked(snapshot.Clone(), BacktestOptions{Mode: ModeTrial})
	if err != nil {
		return err
	}
	if cleanup != nil {
		defer cleanup()
	}
	return bt.PrepareData()
}

// Backtest builds one isolated back-test for the snapshot. The returned function releases everything the run owns
// (never the shared base). With a shared runner the snapshot is forked from the prepared context.
func (r *TrialRunner) Backtest(snapshot *config.Snapshot, opts BacktestOptions) (*BackTest, func(), *errs.Error) {
	if r == nil {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "trial runner is required")
	}
	if r.open != nil {
		r.mu.Lock()
		if err := r.openSharedLocked(snapshot); err != nil {
			r.mu.Unlock()
			return nil, nil, err
		}
		r.mu.Unlock()
	}
	return r.backtestLocked(snapshot, opts)
}

// backtestLocked does not hold the lock for the run: r.shared is immutable once set.
func (r *TrialRunner) backtestLocked(snapshot *config.Snapshot, opts BacktestOptions) (*BackTest, func(), *errs.Error) {
	if snapshot == nil || snapshot.View() == nil || snapshot.View().TimeRange == nil {
		return nil, nil, errs.NewMsg(core.ErrBadConfig, "backtest time range is required")
	}
	if r.open == nil {
		if r.factory == nil {
			return nil, nil, errs.NewMsg(core.ErrRunTime, "trial runner has no backtest factory")
		}
		return r.factory(snapshot, opts)
	}
	shared := r.shared
	deps, shutdown, err := shared.base.Forker.ForkDeps(biz.ForkSpec{Config: snapshot.View(), StartAt: snapshot.View().TimeRange.StartMS, Logger: opts.Logger})
	if err != nil {
		return nil, nil, errs.New(core.ErrRunTime, err)
	}
	deps.Data.SetBarCache(shared.cache)
	bt, btErr := NewBackTest(deps, opts)
	if btErr != nil {
		shutdown()
		return nil, nil, btErr
	}
	return bt, shutdown, nil
}

// Close shuts the base runtime down. Runs still in flight must have finished.
func (r *TrialRunner) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.closeLocked()
}

func (r *TrialRunner) closeLocked() {
	if r.shared != nil && r.shared.closeBase != nil {
		r.shared.closeBase()
	}
	r.shared, r.prepared = nil, false
}

func (r *TrialRunner) String() string {
	return fmt.Sprintf("TrialRunner(parallel=%d, shared=%v)", r.Parallel(), r.open != nil)
}
