package script

import (
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
)

// DefaultMaxFailures is the number of consecutive failures after which the
// active version is rolled back automatically.
const DefaultMaxFailures = 5

// RegistryOptions tunes a Registry.
type RegistryOptions struct {
	MaxFailures    int                             // 0: DefaultMaxFailures
	OnAutoRollback func(name string, from, to int) // to==0: no healthy version, script disabled
}

type regEntry struct {
	prog     atomic.Pointer[Program]
	version  atomic.Int32
	failures atomic.Int32
	bad      map[int]bool // versions that tripped the health guard (guarded by Registry.mu)
}

// Registry holds the live Program per script name with atomic hot swap.
// In-flight calls keep the *Program they obtained from Get, so a swap never
// affects them.
type Registry struct {
	store Store
	opts  RegistryOptions

	mu      sync.Mutex // serializes mutations
	rw      sync.RWMutex
	entries map[string]*regEntry

	subMu sync.RWMutex
	subs  map[int]func(name string, old, new *Program)
	subID int
}

// NewRegistry creates a registry on top of store.
func NewRegistry(store Store, opts ...RegistryOptions) *Registry {
	r := &Registry{store: store, entries: map[string]*regEntry{}, subs: map[int]func(string, *Program, *Program){}}
	if len(opts) > 0 {
		r.opts = opts[0]
	}
	if r.opts.MaxFailures <= 0 {
		r.opts.MaxFailures = DefaultMaxFailures
	}
	return r
}

func (r *Registry) entry(name string, create bool) *regEntry {
	r.rw.RLock()
	e := r.entries[name]
	r.rw.RUnlock()
	if e != nil || !create {
		return e
	}
	r.rw.Lock()
	defer r.rw.Unlock()
	if e = r.entries[name]; e == nil {
		e = &regEntry{bad: map[int]bool{}}
		r.entries[name] = e
	}
	return e
}

// Subscribe registers a listener called after every swap (activate, rollback,
// disable, auto rollback). old/new may be nil. Returns an unsubscribe func.
func (r *Registry) Subscribe(fn func(name string, old, new *Program)) (unsubscribe func()) {
	r.subMu.Lock()
	r.subID++
	id := r.subID
	r.subs[id] = fn
	r.subMu.Unlock()
	return func() {
		r.subMu.Lock()
		delete(r.subs, id)
		r.subMu.Unlock()
	}
}

func (r *Registry) emit(name string, old, new *Program) {
	r.subMu.RLock()
	fns := make([]func(string, *Program, *Program), 0, len(r.subs))
	for _, f := range r.subs {
		fns = append(fns, f)
	}
	r.subMu.RUnlock()
	for _, f := range fns {
		func() {
			defer func() { _ = recover() }()
			f(name, old, new)
		}()
	}
}

// Get returns the live program or nil.
func (r *Registry) Get(name string) *Program {
	if e := r.entry(name, false); e != nil {
		return e.prog.Load()
	}
	return nil
}

// Version returns the live version number (0 if none).
func (r *Registry) Version(name string) int {
	if e := r.entry(name, false); e != nil && e.prog.Load() != nil {
		return int(e.version.Load())
	}
	return 0
}

func (r *Registry) compileVersion(name string, version int) (*Program, int, error) {
	src, vi, err := r.store.Get(name, version)
	if err != nil {
		return nil, 0, err
	}
	p, err := Compile(name, src, "")
	if err != nil {
		return nil, 0, err
	}
	return p, vi.N, nil
}

func (r *Registry) swap(name string, p *Program, ver int) (old *Program) {
	e := r.entry(name, true)
	e.failures.Store(0)
	e.version.Store(int32(ver))
	return e.prog.Swap(p)
}

// Load compiles and installs the store's active version of name without
// changing the store. Returns (nil, nil) when nothing is active.
func (r *Registry) Load(name string) (*Program, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	ver, _, err := r.store.Active(name)
	if err != nil {
		return nil, err
	}
	if ver == 0 {
		if old := r.swap(name, nil, 0); old != nil {
			defer r.emit(name, old, nil)
		}
		return nil, nil
	}
	p, n, err := r.compileVersion(name, ver)
	if err != nil {
		return nil, err
	}
	old := r.swap(name, p, n)
	if old != p {
		defer r.emit(name, old, p)
	}
	return p, nil
}

// LoadAll loads every script that has an active version; per-script errors are
// joined and do not stop the others.
func (r *Registry) LoadAll() error {
	names, err := r.store.List()
	if err != nil {
		return err
	}
	var errs []error
	for _, n := range names {
		if _, err := r.Load(n); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", n, err))
		}
	}
	return errors.Join(errs...)
}

// Activate compiles version (<=0: latest), persists it as active and swaps it
// in atomically. Compile errors leave the current version untouched.
func (r *Registry) Activate(name string, version int) (*Program, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, n, err := r.compileVersion(name, version)
	if err != nil {
		return nil, err
	}
	if err := r.store.SetActive(name, n); err != nil {
		return nil, err
	}
	e := r.entry(name, true)
	delete(e.bad, n) // explicit activation clears a previous health verdict
	old := r.swap(name, p, n)
	defer r.emit(name, old, p)
	return p, nil
}

// rollbackLocked switches to a healthy, compilable version that has been active before: a version that was
// only stored never goes live this way. An automatic rollback (markBad) takes the one activated most recently;
// a requested one takes the nearest lower version. Returns ErrNoPrevious when there is none.
func (r *Registry) rollbackLocked(name string, markBad bool) (*Program, int, error) {
	e := r.entry(name, true)
	cur := int(e.version.Load())
	if cur == 0 {
		ver, _, err := r.store.Active(name)
		if err != nil {
			return nil, 0, err
		}
		cur = ver
	}
	if markBad && cur > 0 {
		e.bad[cur] = true
	}
	candidates, err := r.store.Activated(name)
	if err != nil {
		return nil, 0, err
	}
	if !markBad {
		slices.Sort(candidates)
	}
	for i := len(candidates) - 1; i >= 0; i-- {
		v := candidates[i]
		if v == cur || !markBad && v > cur || e.bad[v] {
			continue
		}
		p, n, err := r.compileVersion(name, v)
		if err != nil {
			e.bad[v] = true
			continue
		}
		if err := r.store.SetActive(name, n); err != nil {
			return nil, 0, err
		}
		old := r.swap(name, p, n)
		defer r.emit(name, old, p)
		return p, n, nil
	}
	return nil, 0, ErrNoPrevious
}

// ErrNoPrevious means there is no earlier healthy version to roll back to.
var ErrNoPrevious = errors.New("script: no previous healthy version to roll back to")

// Rollback activates the nearest earlier healthy version.
func (r *Registry) Rollback(name string) (*Program, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, _, err := r.rollbackLocked(name, false)
	return p, err
}

// Disable deactivates the script (the version history is kept).
func (r *Registry) Disable(name string) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if err := r.store.SetActive(name, 0); err != nil {
		return err
	}
	if old := r.swap(name, nil, 0); old != nil {
		defer r.emit(name, old, nil)
	}
	return nil
}

// ReportSuccess clears the consecutive failure counter.
func (r *Registry) ReportSuccess(name string) {
	if e := r.entry(name, false); e != nil {
		e.failures.Store(0)
	}
}

// ReportFailure counts one failure of the live version; after MaxFailures
// consecutive failures the version is rolled back to the previous healthy one
// (or the script is disabled when none exists). Returns true if it rolled back.
func (r *Registry) ReportFailure(name string) bool { return r.reportFailure(name, nil) }

// ReportFailureFor is like ReportFailure but ignores failures of a program that
// is no longer live (late reports from in-flight calls after a swap).
func (r *Registry) ReportFailureFor(name string, p *Program) bool { return r.reportFailure(name, p) }

func (r *Registry) reportFailure(name string, p *Program) bool {
	e := r.entry(name, false)
	if e == nil {
		return false
	}
	live := e.prog.Load()
	if live == nil || (p != nil && p != live) {
		return false
	}
	if int(e.failures.Add(1)) < r.opts.MaxFailures {
		return false
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if e.prog.Load() != live { // someone else already swapped
		return false
	}
	from := int(e.version.Load())
	_, to, err := r.rollbackLocked(name, true)
	if err != nil {
		to = 0
		_ = r.store.SetActive(name, 0)
		if old := r.swap(name, nil, 0); old != nil {
			defer r.emit(name, old, nil)
		}
	}
	if r.opts.OnAutoRollback != nil {
		defer r.opts.OnAutoRollback(name, from, to)
	}
	return true
}
