package signal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sync"

	"github.com/banbox/banbot/script"
)

// maxKVKeys and maxKVTotalBytes bound the ctx.kv of one script.
const (
	maxKVKeys       = 1000
	maxKVTotalBytes = 1 << 20
)

// KVStore persists ctx.kv per script. It outlives hot swaps, restarts and meta.stateVersion changes; Delete
// removes a script's entries when the script is disabled.
type KVStore interface {
	Get(id, key string) (any, bool, error)
	Apply(id string, ops []script.KVOp) error // the writes of one successful call, in order
	Delete(id string) error
}

// FileKVStore keeps the entries of every script in <dir>/<id>.json.
type FileKVStore struct {
	dir string // empty: in memory only
	mu  sync.Mutex
	mem map[string]map[string]any
}

func NewFileKVStore(dir string) *FileKVStore {
	return &FileKVStore{dir: dir, mem: map[string]map[string]any{}}
}

func (s *FileKVStore) path(id string) string {
	return filepath.Join(s.dir, unsafeID.ReplaceAllString(id, "_")+".json")
}

func (s *FileKVStore) loadLocked(id string) (map[string]any, error) {
	if m := s.mem[id]; m != nil {
		return m, nil
	}
	m := map[string]any{}
	if s.dir != "" {
		raw, err := os.ReadFile(s.path(id))
		if err == nil {
			err = json.Unmarshal(raw, &m)
		}
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
	}
	s.mem[id] = m
	return m, nil
}

func (s *FileKVStore) Get(id, key string) (any, bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, err := s.loadLocked(id)
	if err != nil {
		return nil, false, err
	}
	v, ok := m[key]
	return v, ok, nil
}

func (s *FileKVStore) Apply(id string, ops []script.KVOp) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	cur, err := s.loadLocked(id)
	if err != nil {
		return err
	}
	next := maps.Clone(cur)
	for _, op := range ops {
		if op.Delete {
			delete(next, op.Key)
		} else {
			next[op.Key] = op.Value
		}
	}
	if len(next) > maxKVKeys {
		return &script.ScriptError{Kind: "limit", Message: fmt.Sprintf("too many kv keys (max %d)", maxKVKeys)}
	}
	raw, err := json.Marshal(next)
	if err != nil {
		return err
	}
	if len(raw) > maxKVTotalBytes {
		return &script.ScriptError{Kind: "limit", Message: fmt.Sprintf("ctx.kv too large (%d bytes, max %d)", len(raw), maxKVTotalBytes)}
	}
	if s.dir != "" {
		if err = os.MkdirAll(s.dir, 0o755); err != nil {
			return err
		}
		tmp := s.path(id) + ".tmp"
		if err = os.WriteFile(tmp, raw, 0o600); err != nil {
			return err
		}
		if err = os.Rename(tmp, s.path(id)); err != nil {
			return err
		}
	}
	s.mem[id] = next
	return nil
}

func (s *FileKVStore) Delete(id string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.mem, id)
	if s.dir == "" {
		return nil
	}
	if err := os.Remove(s.path(id)); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	return nil
}

// kvView is the read face of one script's entries during a call; writes are captured in the Result.
type kvView struct {
	s  KVStore
	id string
}

func (v kvView) Get(_ context.Context, key string) (any, bool, error) { return v.s.Get(v.id, key) }
func (v kvView) Set(context.Context, string, any) error {
	return errors.New("scriptsignal: kv writes are applied from the call result")
}
func (v kvView) Delete(context.Context, string) error {
	return errors.New("scriptsignal: kv writes are applied from the call result")
}
