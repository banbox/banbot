package script

import (
	"path/filepath"
	"sync"
)

type shared struct {
	store Store
	reg   *Registry
}

// SharedSet is the file store and registry of every script directory one process owner (entry.Root) uses. All
// hosts of that owner (dev server, live runtimes, backtests, MCP tools) take their store and registry from the
// same set, so activating or rolling back a version reaches every consumer. Independent sets (tests, embedded
// hosts) never share a registry, even for the same directory.
type SharedSet struct {
	mu    sync.Mutex
	byDir map[string]*shared // clean dir -> store and registry
}

// NewSharedSet returns an empty set.
func NewSharedSet() *SharedSet { return &SharedSet{byDir: make(map[string]*shared)} }

// Get returns the file store and registry of one script directory, creating and loading them on first use. A
// load error is returned with the usable store and registry (scripts that failed to load stay inactive); it is
// reported once, by the call that created them.
func (s *SharedSet) Get(dir string) (Store, *Registry, error) {
	dir = filepath.Clean(dir)
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.byDir[dir]; ok {
		return v.store, v.reg, nil
	}
	store := NewFileStore(dir)
	reg := NewRegistry(store, RegistryOptions{OnAutoRollback: RecordAutoRollbacks(store, nil)})
	loadErr := reg.LoadAll()
	s.byDir[dir] = &shared{store: store, reg: reg}
	return store, reg, loadErr
}
