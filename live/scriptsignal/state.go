package scriptsignal

import (
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"regexp"
	"sync"
)

// FileStateStore keeps ctx.state of every script in <dir>/<id>.json. The file
// records the version hash that wrote the state and the script's stateVersion;
// a different stateVersion discards the state (the script declares that the
// old shape is incompatible), a different hash alone keeps it.
type FileStateStore struct {
	dir string
	mu  sync.Mutex
}

type stateFile struct {
	Hash         string                    `json:"hash"`
	StateVersion int                       `json:"state_version"`
	States       map[string]map[string]any `json:"states"`
}

var unsafeID = regexp.MustCompile(`[^A-Za-z0-9_.-]`)

func NewFileStateStore(dir string) *FileStateStore { return &FileStateStore{dir: dir} }

func (s *FileStateStore) path(id string) string {
	return filepath.Join(s.dir, unsafeID.ReplaceAllString(id, "_")+".json")
}

func (s *FileStateStore) read(id string) (*stateFile, error) {
	raw, err := os.ReadFile(s.path(id))
	if err != nil {
		return nil, err
	}
	var f stateFile
	if err = json.Unmarshal(raw, &f); err != nil {
		return nil, err
	}
	return &f, nil
}

func (s *FileStateStore) Load(id, key string, stateVersion int) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.read(id)
	if err != nil || f.StateVersion != stateVersion {
		return map[string]any{}
	}
	if st := f.States[key]; st != nil {
		return st
	}
	return map[string]any{}
}

func (s *FileStateStore) Save(id, key, hash string, stateVersion int, state map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	f, err := s.read(id)
	if err != nil || f.StateVersion != stateVersion {
		f = &stateFile{States: map[string]map[string]any{}}
	}
	if f.States == nil {
		f.States = map[string]map[string]any{}
	}
	f.Hash, f.StateVersion = hash, stateVersion
	f.States[key] = state
	raw, err := json.Marshal(f)
	if err != nil {
		return err
	}
	if err = os.MkdirAll(s.dir, 0o755); err != nil {
		return err
	}
	tmp := s.path(id) + ".tmp"
	if err = os.WriteFile(tmp, raw, 0o600); err != nil {
		return err
	}
	return os.Rename(tmp, s.path(id))
}

func (s *FileStateStore) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	err := os.Remove(s.path(id))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

// MemStateStore is an in-memory StateStore for tests and dry runs.
type MemStateStore struct {
	mu sync.Mutex
	m  map[string]map[string]any
	sv map[string]int
}

func NewMemStateStore() *MemStateStore {
	return &MemStateStore{m: map[string]map[string]any{}, sv: map[string]int{}}
}

func (s *MemStateStore) Load(id, key string, stateVersion int) map[string]any {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sv[id] != stateVersion {
		return map[string]any{}
	}
	if st := s.m[id+"|"+key]; st != nil {
		return st
	}
	return map[string]any{}
}

func (s *MemStateStore) Save(id, key, _ string, stateVersion int, state map[string]any) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sv[id] = stateVersion
	s.m[id+"|"+key] = state
	return nil
}

func (s *MemStateStore) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	for k := range s.m {
		if len(k) > len(id) && k[:len(id)+1] == id+"|" {
			delete(s.m, k)
		}
	}
	delete(s.sv, id)
	return nil
}
