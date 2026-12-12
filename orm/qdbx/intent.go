package qdbx

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
)

const intentVersion = 1

// Intent is the durable record of a table swap in progress. It is written before the first RENAME and removed
// after the swap is verified or rolled back, so an interrupted process can finish or undo the swap on restart.
type Intent struct {
	Version         int
	Kind            string
	Source          string
	Temp            string
	Backup          string
	SIDColumn       string
	SourcePredicate string
	TableSnapshot   *TableSnapshot
	CompactMeta     *CompactSpec
	CompactSnapshot *CompactSnapshot
}

// IntentStore persists swap intents by source table name.
type IntentStore interface {
	Load(table string) (*Intent, error)
	Save(*Intent) error
	Remove(table string) error
}

// FileIntentStore keeps one fsynced JSON file per source table below Root. An empty Root has no storage: Load
// finds nothing and Save fails, so a swap cannot start without a recovery identity.
type FileIntentStore struct{ Root string }

func (s *FileIntentStore) path(table string) (string, error) {
	if s.Root == "" {
		return "", errors.New("QuestDB rewrite intent storage identity is empty")
	}
	name := strings.NewReplacer("/", "_", "\\", "_").Replace(table)
	if name == "" || name == "." || name == ".." {
		return "", fmt.Errorf("invalid QuestDB rewrite source table %q", table)
	}
	return filepath.Join(s.Root, name+".swap.json"), nil
}

// Load returns the pending intent of table, nil when there is none.
func (s *FileIntentStore) Load(table string) (*Intent, error) {
	if s.Root == "" {
		return nil, nil
	}
	path, err := s.path(table)
	if err != nil {
		return nil, err
	}
	data, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read QuestDB rewrite intent: %w", err)
	}
	var intent Intent
	if err := json.Unmarshal(data, &intent); err != nil {
		return nil, fmt.Errorf("decode QuestDB rewrite intent %s: %w", path, err)
	}
	if intent.Version != intentVersion || intent.Source != table || intent.Temp == "" || intent.Backup == "" {
		return nil, fmt.Errorf("invalid QuestDB rewrite intent for %s", table)
	}
	return &intent, nil
}

// Save durably records the intent: temp file, fsync, atomic publish, directory fsync.
func (s *FileIntentStore) Save(intent *Intent) error {
	path, err := s.path(intent.Source)
	if err != nil {
		return err
	}
	if err := os.MkdirAll(s.Root, 0o755); err != nil {
		return fmt.Errorf("create QuestDB rewrite intent directory: %w", err)
	}
	data, err := json.Marshal(intent)
	if err != nil {
		return fmt.Errorf("encode QuestDB rewrite intent: %w", err)
	}
	tmp := path + ".tmp"
	file, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0o600)
	if err != nil {
		return fmt.Errorf("create QuestDB rewrite intent: %w", err)
	}
	_, writeErr := file.Write(data)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		return fmt.Errorf("persist QuestDB rewrite intent: %w", err)
	}
	if err := PublishRecoveryFile(tmp, path); err != nil {
		return fmt.Errorf("activate QuestDB rewrite intent: %w", err)
	}
	return syncIntentDir(s.Root)
}

// Remove deletes the intent of table; a missing intent is not an error.
func (s *FileIntentStore) Remove(table string) error {
	path, err := s.path(table)
	if err != nil {
		return err
	}
	if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("remove QuestDB rewrite intent: %w", err)
	}
	return syncIntentDir(s.Root)
}

func syncIntentDir(path string) error {
	if err := SyncDirectory(path); err != nil {
		return fmt.Errorf("sync QuestDB rewrite intent directory: %w", err)
	}
	return nil
}

// MemIntentStore is an in-memory IntentStore for tests. Hooks let a test fail a step.
type MemIntentStore struct {
	mu      sync.Mutex
	intents map[string]*Intent
	// SaveErr, LoadErr and RemoveErr, when set, are returned by the matching call.
	SaveErr, LoadErr, RemoveErr error
}

// NewMemIntentStore creates an empty in-memory store.
func NewMemIntentStore() *MemIntentStore {
	return &MemIntentStore{intents: map[string]*Intent{}}
}

func (s *MemIntentStore) Load(table string) (*Intent, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.LoadErr != nil {
		return nil, s.LoadErr
	}
	intent := s.intents[table]
	if intent == nil {
		return nil, nil
	}
	cp := *intent
	return &cp, nil
}

func (s *MemIntentStore) Save(intent *Intent) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.SaveErr != nil {
		return s.SaveErr
	}
	if s.intents == nil {
		s.intents = map[string]*Intent{}
	}
	cp := *intent
	s.intents[intent.Source] = &cp
	return nil
}

func (s *MemIntentStore) Remove(table string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.RemoveErr != nil {
		return s.RemoveErr
	}
	delete(s.intents, table)
	return nil
}

// Pending reports whether an intent of table is stored.
func (s *MemIntentStore) Pending(table string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.intents[table] != nil
}
