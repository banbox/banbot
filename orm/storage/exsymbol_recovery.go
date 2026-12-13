package storage

import (
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/banbox/banbot/orm/qdbx"
)

// recoverySync is the durability barrier of the recovery markers: it fsyncs marker files and the directories
// that hold them. StorageHooks.SyncRecoveryFile and SyncRecoveryDir replace the two steps in tests.
type RecoverySync struct{ Hooks *StorageHooks }

func (rs RecoverySync) File(f *os.File) error {
	if rs.Hooks != nil && rs.Hooks.SyncRecoveryFile != nil {
		return rs.Hooks.SyncRecoveryFile(f)
	}
	return f.Sync()
}

func (rs RecoverySync) Dir(path string) error {
	if rs.Hooks != nil && rs.Hooks.SyncRecoveryDir != nil {
		return rs.Hooks.SyncRecoveryDir(path)
	}
	return qdbx.SyncDirectory(path)
}

// recoverySync is the durability barrier of the markers written for this storage.
func (s *Storage) RecoverySync() RecoverySync { return RecoverySync{Hooks: s.hooks()} }

func (q *Queries) RecoverySync() RecoverySync { return q.Store.RecoverySync() }

func WriteAndSyncExSymbolRecoveryFile(rs RecoverySync, file *os.File, payload []byte) error {
	written, err := file.Write(payload)
	if err != nil {
		return err
	}
	if written != len(payload) {
		return io.ErrShortWrite
	}
	return rs.File(file)
}

func EnsureExSymbolRecoveryDir(rs RecoverySync, root string) error {
	root = filepath.Clean(root)
	missing := make([]string, 0, 1)
	for path := root; ; path = filepath.Dir(path) {
		info, err := os.Stat(path)
		if err == nil {
			if !info.IsDir() {
				return fmt.Errorf("create exsymbol recovery directory: %s is not a directory", path)
			}
			break
		}
		if !os.IsNotExist(err) {
			return fmt.Errorf("inspect exsymbol recovery directory %s: %w", path, err)
		}
		parent := filepath.Dir(path)
		if parent == path {
			return fmt.Errorf("create exsymbol recovery directory: no existing parent for %s", root)
		}
		missing = append(missing, path)
	}
	if len(missing) == 0 {
		return nil
	}
	if err := os.MkdirAll(root, 0o755); err != nil {
		return fmt.Errorf("create exsymbol recovery directory: %w", err)
	}
	// Sync each newly-created directory's parent from the filesystem root down
	// so the recovery directory entry is durable even when its parent was new.
	for i := len(missing) - 1; i >= 0; i-- {
		parent := filepath.Dir(missing[i])
		if err := rs.Dir(parent); err != nil {
			return fmt.Errorf("sync created exsymbol recovery directory parent %s: %w", parent, err)
		}
	}
	return nil
}
