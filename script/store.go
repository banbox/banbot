package script

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"sync"
	"time"
)

// VersionInfo is one entry of a script's append-only history.
type VersionInfo struct {
	N         int    `json:"n"`
	Hash      string `json:"hash"`
	CreatedMS int64  `json:"createdMS"`
	Note      string `json:"note,omitempty"`
	Author    string `json:"author,omitempty"`
	// ActivatedMS is when this version was last made active; only set on the
	// currently active version (Active/History), 0 otherwise or for indexes
	// written before activation times were persisted.
	ActivatedMS int64 `json:"activatedMS,omitempty"`
}

// Store persists append-only script versions. Versions are numbered from 1
// and never overwritten. Active is the version the host should run (0 = none).
type Store interface {
	// Put appends a version; same hash as the latest version is idempotent
	// and returns the existing version number.
	Put(name, source, note, author string) (version int, hash string, err error)
	// Get returns the source of a version (version<=0: latest).
	Get(name string, version int) (source string, info VersionInfo, err error)
	List() ([]string, error)
	SetActive(name string, version int) error
	// Active returns the active version (0 if none) and its info.
	Active(name string) (int, VersionInfo, error)
	History(name string) ([]VersionInfo, error)
	// Activated lists the versions that have ever been active, the latest activation last.
	Activated(name string) ([]int, error)
}

// ErrNotFound is returned for unknown scripts/versions.
var ErrNotFound = errors.New("script: not found")

type storeIndex struct {
	Versions []VersionInfo `json:"versions"`
	Active   int           `json:"active"`
	// ActivatedMS is when Active was set (absent in older index files).
	ActivatedMS int64 `json:"activatedMS,omitempty"`
	// Activated holds every version that has been active, in order of its latest activation.
	Activated []int `json:"activated,omitempty"`
}

// activations is Activated, which an index written before it was recorded knows only for the active version.
func (ix *storeIndex) activations() []int {
	if len(ix.Activated) == 0 && ix.Active > 0 {
		return []int{ix.Active}
	}
	return ix.Activated
}

type fileStore struct {
	dir string
	mu  sync.Mutex
}

// NewFileStore keeps <dir>/<name>/<NNNN>.js and <dir>/<name>/index.json.
func NewFileStore(dir string) Store { return &fileStore{dir: dir} }

func checkName(name string) error {
	if !nameRe.MatchString(name) {
		return &ScriptError{Kind: "meta", Message: fmt.Sprintf("invalid script name %q", name),
			Hint: "name 只能含小写字母、数字、下划线、连字符，长度 1~64"}
	}
	return nil
}

// SourceHash is the hash used for store idempotency (raw normalized source).
func sourceHash(src string) string {
	h := sha256.Sum256([]byte(normalizeSource(src)))
	return hex.EncodeToString(h[:])
}

func (s *fileStore) path(name string) string { return filepath.Join(s.dir, name) }

func (s *fileStore) load(name string) (*storeIndex, error) {
	b, err := os.ReadFile(filepath.Join(s.path(name), "index.json"))
	if errors.Is(err, os.ErrNotExist) {
		return nil, ErrNotFound
	}
	if err != nil {
		return nil, err
	}
	var ix storeIndex
	if err := json.Unmarshal(b, &ix); err != nil {
		return nil, fmt.Errorf("script store: corrupt index for %s: %w", name, err)
	}
	return &ix, nil
}

func writeAtomic(path string, data []byte) error {
	tmp, err := os.CreateTemp(filepath.Dir(path), ".tmp-*")
	if err != nil {
		return err
	}
	tn := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tn)
		return err
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tn)
		return err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tn)
		return err
	}
	if err := os.Rename(tn, path); err != nil {
		os.Remove(tn)
		return err
	}
	return nil
}

func (s *fileStore) save(name string, ix *storeIndex) error {
	b, err := json.MarshalIndent(ix, "", "  ")
	if err != nil {
		return err
	}
	return writeAtomic(filepath.Join(s.path(name), "index.json"), b)
}

func (s *fileStore) Put(name, source, note, author string) (int, string, error) {
	if err := checkName(name); err != nil {
		return 0, "", err
	}
	if len(source) > maxSourceBytes {
		return 0, "", &ScriptError{Kind: "limit", Message: "source too large"}
	}
	hash := sourceHash(source)
	s.mu.Lock()
	defer s.mu.Unlock()
	ix, err := s.load(name)
	if errors.Is(err, ErrNotFound) {
		ix = &storeIndex{}
	} else if err != nil {
		return 0, "", err
	}
	if n := len(ix.Versions); n > 0 && ix.Versions[n-1].Hash == hash {
		return ix.Versions[n-1].N, hash, nil
	}
	if err := os.MkdirAll(s.path(name), 0o755); err != nil {
		return 0, "", err
	}
	ver := len(ix.Versions) + 1
	if n := len(ix.Versions); n > 0 {
		ver = ix.Versions[n-1].N + 1
	}
	if err := writeAtomic(filepath.Join(s.path(name), fmt.Sprintf("%04d.js", ver)), []byte(source)); err != nil {
		return 0, "", err
	}
	ix.Versions = append(ix.Versions, VersionInfo{N: ver, Hash: hash, CreatedMS: time.Now().UnixMilli(), Note: note, Author: author})
	if err := s.save(name, ix); err != nil {
		return 0, "", err
	}
	return ver, hash, nil
}

func findVer(ix *storeIndex, version int) (VersionInfo, bool) {
	if version <= 0 {
		if n := len(ix.Versions); n > 0 {
			return ix.Versions[n-1], true
		}
		return VersionInfo{}, false
	}
	for _, v := range ix.Versions {
		if v.N == version {
			return v, true
		}
	}
	return VersionInfo{}, false
}

func (s *fileStore) Get(name string, version int) (string, VersionInfo, error) {
	if err := checkName(name); err != nil {
		return "", VersionInfo{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ix, err := s.load(name)
	if err != nil {
		return "", VersionInfo{}, err
	}
	vi, ok := findVer(ix, version)
	if !ok {
		return "", VersionInfo{}, ErrNotFound
	}
	b, err := os.ReadFile(filepath.Join(s.path(name), fmt.Sprintf("%04d.js", vi.N)))
	if err != nil {
		return "", VersionInfo{}, err
	}
	return string(b), vi, nil
}

func (s *fileStore) List() ([]string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	ents, err := os.ReadDir(s.dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var out []string
	for _, e := range ents {
		if e.IsDir() && nameRe.MatchString(e.Name()) {
			if _, err := os.Stat(filepath.Join(s.dir, e.Name(), "index.json")); err == nil {
				out = append(out, e.Name())
			}
		}
	}
	sort.Strings(out)
	return out, nil
}

func (s *fileStore) SetActive(name string, version int) error {
	if err := checkName(name); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ix, err := s.load(name)
	if err != nil {
		return err
	}
	if version != 0 {
		if _, ok := findVer(ix, version); !ok {
			return ErrNotFound
		}
	}
	ix.Activated = ix.activations()
	ix.Active = version
	ix.ActivatedMS = 0
	if version != 0 {
		ix.Activated = append(slices.DeleteFunc(ix.Activated, func(v int) bool { return v == version }), version)
		ix.ActivatedMS = time.Now().UnixMilli()
	}
	return s.save(name, ix)
}

func (s *fileStore) Active(name string) (int, VersionInfo, error) {
	if err := checkName(name); err != nil {
		return 0, VersionInfo{}, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ix, err := s.load(name)
	if err != nil {
		return 0, VersionInfo{}, err
	}
	if ix.Active == 0 {
		return 0, VersionInfo{}, nil
	}
	vi, ok := findVer(ix, ix.Active)
	if !ok {
		return 0, VersionInfo{}, ErrNotFound
	}
	vi.ActivatedMS = ix.ActivatedMS
	return ix.Active, vi, nil
}

func (s *fileStore) Activated(name string) ([]int, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ix, err := s.load(name)
	if err != nil {
		return nil, err
	}
	return slices.Clone(ix.activations()), nil
}

func (s *fileStore) History(name string) ([]VersionInfo, error) {
	if err := checkName(name); err != nil {
		return nil, err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	ix, err := s.load(name)
	if err != nil {
		return nil, err
	}
	out := append([]VersionInfo(nil), ix.Versions...)
	for i := range out {
		if out[i].N == ix.Active {
			out[i].ActivatedMS = ix.ActivatedMS
		}
	}
	return out, nil
}
