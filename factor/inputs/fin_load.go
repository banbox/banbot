package finputs

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	fcore "github.com/banbox/banbot/factor/core"
	"github.com/banbox/banbot/orm/fin"
)

// FinLoader reads timelines from storage. It is the only database access of the fundamentals paths: the
// production implementation wraps (*ormStorage.Queries).LoadFinTimelines.
type FinLoader interface {
	LoadFin(ctx context.Context, opts fin.FinLoadOptions) (map[int32]*fin.FinTimeline, error)
}

// FinLoaderFunc adapts a function to FinLoader.
type FinLoaderFunc func(ctx context.Context, opts fin.FinLoadOptions) (map[int32]*fin.FinTimeline, error)

func (f FinLoaderFunc) LoadFin(ctx context.Context, opts fin.FinLoadOptions) (map[int32]*fin.FinTimeline, error) {
	return f(ctx, opts)
}

// FinWindow is the time span a set must answer for. ToMS 0 = no upper bound (live).
type FinWindow struct{ FromMS, ToMS int64 }

// LoadFinSet loads every view in specs for the instruments once: one loader call per view. Daily views look
// back by the view's staleness limit (the loader's default when it has none).
func LoadFinSet(ctx context.Context, loader FinLoader, specs []fcore.FinInputSpec, sids []int32, window FinWindow) (*fcore.FinSet, error) {
	if loader == nil {
		return nil, errors.New("factor: fundamentals loader required")
	}
	sids = fcore.SortedSIDs(sids)
	views := make(map[string]map[int32]*fin.FinTimeline, len(specs))
	for _, spec := range specs {
		timelines, err := loader.LoadFin(ctx, fin.FinLoadOptions{Statement: spec.Statement, Period: spec.Period, Sids: sids,
			Fields: slices.Clone(spec.Fields), FromMS: window.FromMS, ToMS: window.ToMS, LookbackMS: spec.MaxAge})
		if err != nil {
			return nil, fmt.Errorf("factor: load %s: %w", spec.Source, err)
		}
		views[spec.Source] = timelines
	}
	return fcore.NewFinSet(views), nil
}

// FinStore is a FinSource whose set is replaced atomically: a live runtime reloads after new reports were
// stored and every later evaluation reads the new set, while an evaluation in flight keeps the one it started
// with. Sessions re-seek their cursors when the set changes; values at grid times already evaluated are not
// recomputed.
type FinStore struct {
	loader FinLoader
	specs  []fcore.FinInputSpec
	window FinWindow
	id     string

	mu   sync.Mutex // serialises reloads
	sids []int32
	set  atomic.Pointer[fcore.FinSet]
}

var finStoreSeq atomic.Uint64

// NewFinStore creates an empty store for the views in specs; call Reload before the first evaluation.
func NewFinStore(loader FinLoader, specs []fcore.FinInputSpec, sids []int32, window FinWindow) *FinStore {
	s := &FinStore{loader: loader, specs: slices.Clone(specs), window: window, sids: fcore.SortedSIDs(sids), id: fmt.Sprintf("fin-store-%d", finStoreSeq.Add(1))}
	s.set.Store(fcore.NewFinSet(nil))
	return s
}

// Reload reads every view again and swaps the set in. On error the previous set stays in place.
func (s *FinStore) Reload(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	set, err := LoadFinSet(ctx, s.loader, s.specs, s.sids, s.window)
	if err != nil {
		return err
	}
	s.set.Store(set)
	return nil
}

// SetSIDs changes the instruments the next Reload reads.
func (s *FinStore) SetSIDs(sids []int32) {
	s.mu.Lock()
	s.sids = fcore.SortedSIDs(sids)
	s.mu.Unlock()
}

// Swap publishes a set built elsewhere.
func (s *FinStore) Swap(set *fcore.FinSet) {
	if set == nil {
		set = fcore.NewFinSet(nil)
	}
	s.set.Store(set)
}

func (s *FinStore) FinSet() *fcore.FinSet     { return s.set.Load() }
func (s *FinStore) FinSourceIdentity() string { return s.id }
