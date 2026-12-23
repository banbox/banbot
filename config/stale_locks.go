package config

import (
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
)

// RemoveStaleSourceLocks deletes the lock files earlier versions left next to strategy sources under dir and
// returns how many were removed. Sources are no longer written under a lock, so only an empty
// "<name>.go.migration.lock" that nobody holds is removed; configuration locks stay. Errors skip the file.
func RemoveStaleSourceLocks(dir string) int {
	removed := 0
	_ = filepath.WalkDir(dir, func(path string, entry fs.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		name := entry.Name()
		if entry.IsDir() {
			if path != dir && (strings.HasPrefix(name, ".") || name == "vendor" || name == "node_modules") {
				return fs.SkipDir
			}
			return nil
		}
		if entry.Type().IsRegular() && strings.HasSuffix(name, ".go.migration.lock") {
			if info, err := entry.Info(); err == nil && info.Size() == 0 && removeUnheldLock(path) {
				removed++
			}
		}
		return nil
	})
	return removed
}

// removeUnheldLock removes the file while holding its lock, so a process that is using it keeps it.
func removeUnheldLock(path string) bool {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return false
	}
	defer file.Close()
	if tryLockFile(file) != nil {
		return false
	}
	if runtime.GOOS == "windows" {
		file.Close()
	}
	return os.Remove(path) == nil
}
