// Package registry provides a generic keyed registry for extension points that
// are populated at init/assembly time and read afterwards (factor ops, filters,
// strategies, notification channels...). Instances are independent, so tests and
// multiple Runtimes can own their own registry.
package registry

import (
	"cmp"
	"fmt"
	"maps"
	"slices"
	"sync"
	"sync/atomic"
)

// ErrFrozen is wrapped by Register errors once the registry is frozen.
var ErrFrozen = fmt.Errorf("registry is frozen")

// Registry maps keys to values. Writes take a lock; after Freeze all reads are
// lock-free against an immutable snapshot and further Register calls fail.
type Registry[K comparable, V any] struct {
	name   string
	mu     sync.RWMutex
	items  map[K]V
	order  []K // registration order
	frozen atomic.Pointer[map[K]V]
}

// New creates an empty registry; name is only used in error messages.
func New[K comparable, V any](name string) *Registry[K, V] {
	return &Registry[K, V]{name: name, items: map[K]V{}}
}

// Register adds a value. It fails on a duplicate key or a frozen registry.
func (r *Registry[K, V]) Register(key K, val V) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frozen.Load() != nil {
		return fmt.Errorf("registry %s: register %v: %w", r.name, key, ErrFrozen)
	}
	if _, ok := r.items[key]; ok {
		return fmt.Errorf("registry %s: duplicate key %v", r.name, key)
	}
	r.items[key] = val
	r.order = append(r.order, key)
	return nil
}

// Set adds or replaces a value (extension registries where re-registering a name overrides it). It fails on a
// frozen registry. A replaced key keeps its original registration position.
func (r *Registry[K, V]) Set(key K, val V) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frozen.Load() != nil {
		return fmt.Errorf("registry %s: set %v: %w", r.name, key, ErrFrozen)
	}
	if _, ok := r.items[key]; !ok {
		r.order = append(r.order, key)
	}
	r.items[key] = val
	return nil
}

// MustRegister is Register that panics on error (for init-time registration).
func (r *Registry[K, V]) MustRegister(key K, val V) {
	if err := r.Register(key, val); err != nil {
		panic(err)
	}
}

// Lookup returns the value and whether the key exists.
func (r *Registry[K, V]) Lookup(key K) (V, bool) {
	if m := r.frozen.Load(); m != nil {
		v, ok := (*m)[key]
		return v, ok
	}
	r.mu.RLock()
	v, ok := r.items[key]
	r.mu.RUnlock()
	return v, ok
}

// GetOrCreate returns the value of key, creating and registering it with create on first use (for process-level
// caches keyed by configuration, such as HTTP clients). create runs under the registry lock, so it must be cheap
// and must not call back into the registry. A frozen registry cannot add keys.
func (r *Registry[K, V]) GetOrCreate(key K, create func() V) (V, error) {
	if v, ok := r.Lookup(key); ok {
		return v, nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if v, ok := r.items[key]; ok {
		return v, nil
	}
	var zero V
	if r.frozen.Load() != nil {
		return zero, fmt.Errorf("registry %s: create %v: %w", r.name, key, ErrFrozen)
	}
	v := create()
	r.items[key] = v
	r.order = append(r.order, key)
	return v, nil
}

// Unregister removes a key. Missing keys are a no-op; a frozen registry rejects removal.
func (r *Registry[K, V]) Unregister(key K) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frozen.Load() != nil {
		return fmt.Errorf("registry %s: unregister %v: %w", r.name, key, ErrFrozen)
	}
	if _, ok := r.items[key]; !ok {
		return nil
	}
	delete(r.items, key)
	r.order = slices.DeleteFunc(r.order, func(k K) bool { return k == key })
	return nil
}

// Update replaces the value of an existing key through fn, atomically with respect to other writers.
// It fails on a missing key or a frozen registry.
func (r *Registry[K, V]) Update(key K, fn func(V) (V, error)) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frozen.Load() != nil {
		return fmt.Errorf("registry %s: update %v: %w", r.name, key, ErrFrozen)
	}
	cur, ok := r.items[key]
	if !ok {
		return fmt.Errorf("registry %s: unknown key %v", r.name, key)
	}
	next, err := fn(cur)
	if err != nil {
		return err
	}
	r.items[key] = next
	return nil
}

// Get returns the value, or the zero value when the key is missing.
func (r *Registry[K, V]) Get(key K) V {
	v, _ := r.Lookup(key)
	return v
}

// Len returns the number of registered keys.
func (r *Registry[K, V]) Len() int {
	if m := r.frozen.Load(); m != nil {
		return len(*m)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return len(r.items)
}

// Snapshot returns a copy of the current contents.
func (r *Registry[K, V]) Snapshot() map[K]V {
	if m := r.frozen.Load(); m != nil {
		return maps.Clone(*m)
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	return maps.Clone(r.items)
}

// Keys returns the keys in registration order.
func (r *Registry[K, V]) Keys() []K {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return slices.Clone(r.order)
}

// Freeze makes the registry immutable; later reads are lock-free. Idempotent.
func (r *Registry[K, V]) Freeze() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.frozen.Load() != nil {
		return
	}
	snap := maps.Clone(r.items)
	r.frozen.Store(&snap)
}

// Frozen reports whether Freeze was called.
func (r *Registry[K, V]) Frozen() bool { return r.frozen.Load() != nil }

// Clone returns an independent, unfrozen copy (for per-Runtime or per-test overrides).
func (r *Registry[K, V]) Clone() *Registry[K, V] {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return &Registry[K, V]{name: r.name, items: maps.Clone(r.items), order: slices.Clone(r.order)}
}

// Names returns the sorted keys of an ordered-key registry.
func Names[K cmp.Ordered, V any](r *Registry[K, V]) []K {
	keys := slices.Collect(maps.Keys(r.Snapshot()))
	slices.Sort(keys)
	return keys
}
