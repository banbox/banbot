package dev

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
)

const reportSnapshotLimit = 512 * 1024

var errInvalidReportSnapshot = errors.New("invalid report configuration snapshot")

// readReportSnapshot walks down from the workspace data directory using open
// directory handles, then reads only the regular file it inspected.
func readReportSnapshot(dataDir, path string) ([]byte, error) {
	if !filepath.IsLocal(path) {
		return nil, errInvalidReportSnapshot
	}
	root, err := os.OpenRoot(dataDir)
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
			return nil, errInvalidReportSnapshot
		}
		child, err := root.OpenRoot(name)
		if err != nil {
			return nil, err
		}
		opened, err := child.Stat(".")
		if err != nil || !os.SameFile(info, opened) {
			child.Close()
			return nil, errInvalidReportSnapshot
		}
		root.Close()
		root = child
	}
	name := parts[len(parts)-1]
	info, err := root.Lstat(name)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() || info.Size() > reportSnapshotLimit {
		return nil, errInvalidReportSnapshot
	}
	file, err := root.OpenFile(name, reportSnapshotOpenFlags, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close()
	opened, err := file.Stat()
	if err != nil || !opened.Mode().IsRegular() || !os.SameFile(info, opened) || opened.Size() > reportSnapshotLimit {
		return nil, errInvalidReportSnapshot
	}
	raw, err := io.ReadAll(io.LimitReader(file, reportSnapshotLimit+1))
	if len(raw) > reportSnapshotLimit {
		return nil, errInvalidReportSnapshot
	}
	return raw, err
}
