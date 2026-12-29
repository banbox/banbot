package config

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/internal/registry"
	"github.com/banbox/banexg/errs"
)

// Configuration loads are read-only. Explicit edits share one atomic boundary.
var configWriteLocks = registry.New[string, *sync.Mutex]("config write lock")

func normalizedConfigPath(path string) (string, error) {
	if strings.HasPrefix(path, "$") || strings.HasPrefix(path, "@") {
		dir := ResolveDataDir("")
		if dir == "" {
			return "", fmt.Errorf("DataDir is required to resolve %s", path)
		}
		path = filepath.Join(dir, strings.TrimLeft(path, "$@\\/"))
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	resolved, err := filepath.EvalSymlinks(abs)
	if err == nil {
		abs = resolved
	} else if !os.IsNotExist(err) {
		return "", err
	}
	return filepath.Clean(abs), nil
}

func lockConfigPaths(paths []string) func() {
	keys := slices.Clone(paths)
	if runtime.GOOS == "windows" {
		for i := range keys {
			keys[i] = strings.ToLower(keys[i])
		}
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	locks := make([]*sync.Mutex, 0, len(keys))
	for _, key := range keys {
		lock, _ := configWriteLocks.GetOrCreate(key, func() *sync.Mutex { return &sync.Mutex{} })
		lock.Lock()
		locks = append(locks, lock)
	}
	return func() {
		for i := len(locks) - 1; i >= 0; i-- {
			locks[i].Unlock()
		}
	}
}

func verifySource(path string, expected []byte) error {
	raw, err := os.ReadFile(path)
	if os.IsNotExist(err) && expected == nil {
		return nil
	}
	if err != nil {
		return fmt.Errorf("%s: source reread: %w", path, err)
	}
	if expected == nil {
		return fmt.Errorf("%s: source edit conflict; expected a new file", path)
	}
	if sha256.Sum256(raw) != sha256.Sum256(expected) {
		return fmt.Errorf("%s: source edit conflict; configuration not overwritten", path)
	}
	return nil
}

func writeConfigFile(file *os.File, raw []byte, mode os.FileMode) error {
	defer file.Close()
	if err := file.Chmod(mode); err != nil {
		return err
	}
	if _, err := file.Write(raw); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	return file.Close()
}

func replaceConfig(path string, expected, candidate []byte, mode os.FileMode) error {
	file, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".migrate.*")
	if err != nil {
		return fmt.Errorf("%s: prepare replacement: %w", path, err)
	}
	name := file.Name()
	defer os.Remove(name)
	if err := writeConfigFile(file, candidate, mode); err != nil {
		return fmt.Errorf("%s: write replacement: %w", path, err)
	}
	if _, statErr := os.Stat(path); statErr == nil {
		if err := preserveConfigPermissions(path, name); err != nil {
			return fmt.Errorf("%s: preserve permissions: %w", path, err)
		}
	}
	actual, err := os.ReadFile(name)
	if err != nil {
		return err
	}
	if !bytes.Equal(actual, candidate) {
		return fmt.Errorf("%s: replacement verification failed", path)
	}
	if err := verifySource(path, expected); err != nil {
		return err
	}
	if err := os.Rename(name, path); err != nil {
		return fmt.Errorf("%s: atomic replacement: %w", path, err)
	}
	return syncConfigDir(filepath.Dir(path))
}

// WriteConfigAtomic is the shared application-edit boundary. expected must be
// the bytes originally read by the editor, so stale updates fail explicitly.
// The advisory lock file <path>.migration.lock, which also excludes a migration
// running in another process, is left in place: removing a locked file races.
func WriteConfigAtomic(path string, expected, candidate []byte) *errs.Error {
	return writeAtomic(path, expected, candidate, true)
}

// WriteSourceAtomic is WriteConfigAtomic for a file that is never migrated (strategy source and other project
// files): the same stale-content check and atomic replacement, and no lock file next to it.
func WriteSourceAtomic(path string, expected, candidate []byte) *errs.Error {
	return writeAtomic(path, expected, candidate, false)
}

func writeAtomic(path string, expected, candidate []byte, fileLock bool) *errs.Error {
	resolved, err := normalizedConfigPath(path)
	if err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	unlock := lockConfigPaths([]string{resolved})
	defer unlock()
	if fileLock {
		lock, err := acquireConfigFileLock(resolved)
		if err != nil {
			return errs.New(core.ErrBadConfig, err)
		}
		defer releaseConfigFileLock(lock)
	}
	info, err := os.Stat(resolved)
	mode := os.FileMode(0600)
	if err != nil && !(os.IsNotExist(err) && expected == nil) {
		return errs.New(core.ErrBadConfig, err)
	}
	if info != nil {
		mode = info.Mode().Perm()
	}
	if err := replaceConfig(resolved, expected, candidate, mode); err != nil {
		return errs.New(core.ErrBadConfig, err)
	}
	return nil
}
