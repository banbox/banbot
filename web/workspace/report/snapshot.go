package report

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

// SnapshotLimit bounds the configuration snapshot a report reader accepts.
const SnapshotLimit = 512 * 1024

// ErrInvalidSnapshot marks a snapshot or report file that is oversize, not a regular file or outside its root.
var ErrInvalidSnapshot = errors.New("invalid report configuration snapshot")

// ReadSnapshot reads one bounded snapshot file below dataDir.
func ReadSnapshot(dataDir, path string) ([]byte, error) {
	file, err := OpenWorkspaceFile(dataDir, path)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	raw, err := io.ReadAll(io.LimitReader(file, SnapshotLimit+1))
	if len(raw) > SnapshotLimit {
		return nil, ErrInvalidSnapshot
	}
	return raw, err
}

// OpenWorkspaceFile pins each directory and returns only the regular file it inspected.
func OpenWorkspaceFile(baseDir, path string) (*os.File, error) {
	if !filepath.IsLocal(path) {
		return nil, ErrInvalidSnapshot
	}
	root, err := os.OpenRoot(baseDir)
	if err != nil {
		return nil, err
	}
	defer func() { root.Close() }()
	parts := strings.Split(filepath.Clean(path), string(os.PathSeparator))
	for _, name := range parts[:len(parts)-1] {
		info, err := root.Lstat(name)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, ErrInvalidSnapshot
		}
		child, err := root.OpenRoot(name)
		if err != nil {
			return nil, err
		}
		opened, err := child.Stat(".")
		if err != nil || !os.SameFile(info, opened) {
			child.Close()
			return nil, ErrInvalidSnapshot
		}
		root.Close()
		root = child
	}
	name := parts[len(parts)-1]
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, ErrInvalidSnapshot
	}
	file, err := root.OpenFile(name, snapshotOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	opened, err := file.Stat()
	if err != nil || !opened.Mode().IsRegular() || !os.SameFile(info, opened) {
		file.Close()
		return nil, ErrInvalidSnapshot
	}
	return file, nil
}
