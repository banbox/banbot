package engine

// Ext returns the extension value stored on the State under key, nil when none. Extensions let a package
// that strat must not import (for example the JS strategy adapter) keep per-State wiring on the State.
func (s *State) Ext(key any) any {
	if s == nil {
		return nil
	}
	v, _ := s.ext.Load(key)
	return v
}

// SetExt stores an extension value under key.
func (s *State) SetExt(key, val any) {
	if s != nil {
		s.ext.Store(key, val)
	}
}

// LoadOrStoreExt returns the existing extension under key, or stores and returns val.
func (s *State) LoadOrStoreExt(key, val any) any {
	if s == nil {
		return nil
	}
	v, _ := s.ext.LoadOrStore(key, val)
	return v
}
