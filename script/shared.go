package script

import (
	"path/filepath"
	"sync"
)

type shared struct {
	store Store
	reg   *Registry
}

var sharedByDir sync.Map // clean dir -> *shared

// Shared returns the process-wide file store and registry of one script
// directory, creating and loading them on first use. All hosts of a process
// (dev server, live runtimes, backtests, MCP tools) use it, so activating or
// rolling back a version reaches every consumer. A load error is returned with
// the usable store and registry (scripts that failed to load stay inactive).
func Shared(dir string) (Store, *Registry, error) {
	dir = filepath.Clean(dir)
	if v, ok := sharedByDir.Load(dir); ok {
		s := v.(*shared)
		return s.store, s.reg, nil
	}
	store := NewFileStore(dir)
	reg := NewRegistry(store, RegistryOptions{OnAutoRollback: RecordAutoRollbacks(store, nil)})
	loadErr := reg.LoadAll()
	actual, loaded := sharedByDir.LoadOrStore(dir, &shared{store: store, reg: reg})
	s := actual.(*shared)
	if loaded {
		return s.store, s.reg, nil
	}
	return s.store, s.reg, loadErr
}
