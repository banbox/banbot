package scriptsignal

import (
	"encoding/json"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"sync"
)

// ActivationStore persists which scripts are enabled with which run
// configuration, so a restart restores them. The script source itself lives in
// the script store; only the activation is kept here.
type ActivationStore struct {
	path string
	mu   sync.Mutex
	m    map[string]Activation
}

// OpenActivationStore loads path (a missing file is an empty store).
func OpenActivationStore(path string) (*ActivationStore, error) {
	s := &ActivationStore{path: path, m: map[string]Activation{}}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return s, nil
	}
	if err != nil {
		return nil, err
	}
	if err = json.Unmarshal(raw, &s.m); err != nil {
		return nil, err
	}
	if s.m == nil {
		s.m = map[string]Activation{}
	}
	return s, nil
}

func (s *ActivationStore) All() map[string]Activation {
	s.mu.Lock()
	defer s.mu.Unlock()
	return maps.Clone(s.m)
}

func (s *ActivationStore) Get(id string) (Activation, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	a, ok := s.m[id]
	return a, ok
}

func (s *ActivationStore) Put(id string, a Activation) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, had := s.m[id]
	s.m[id] = a
	if err := s.flushLocked(); err != nil {
		if had {
			s.m[id] = old
		} else {
			delete(s.m, id)
		}
		return err
	}
	return nil
}

func (s *ActivationStore) Remove(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	old, had := s.m[id]
	if !had {
		return nil
	}
	delete(s.m, id)
	if err := s.flushLocked(); err != nil {
		s.m[id] = old
		return err
	}
	return nil
}

func (s *ActivationStore) flushLocked() error {
	if s.path == "" {
		return nil
	}
	raw, err := json.MarshalIndent(s.m, "", " ")
	if err != nil {
		return err
	}
	if err = os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err = os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path)
}
