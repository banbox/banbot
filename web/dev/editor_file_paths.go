package dev

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/web/workspace/pkg"
	"github.com/gofiber/fiber/v2"
)

func (s *DevServer) editorFileOpPath(root, path string, protectParent bool) (string, error) {
	rel, err := filepath.Rel(root, path)
	if err != nil || !filepath.IsLocal(rel) {
		return "", fiber.NewError(fiber.StatusBadRequest, "path escapes root dir")
	}
	if deployPathConflict(path, s.DataDir(), protectParent) {
		return "", fiber.NewError(fiber.StatusForbidden, "managed deployment files are private")
	}
	current := root
	for _, name := range strings.Split(rel, string(os.PathSeparator)) {
		current = filepath.Join(current, name)
		info, err := os.Lstat(current)
		if errors.Is(err, os.ErrNotExist) {
			break
		}
		if err != nil {
			return "", err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return "", fiber.NewError(fiber.StatusForbidden, "file operations require paths without symbolic links")
		}
	}
	return path, nil
}

func (s *DevServer) checkEditorCopyPaths(root, src, dst string) error {
	return filepath.WalkDir(src, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return fiber.NewError(fiber.StatusForbidden, "file operations require paths without symbolic links")
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		_, err = s.editorFileOpPath(root, filepath.Join(dst, rel), true)
		return err
	})
}

func (s *DevServer) checkNewStrategyPaths(folder string) error {
	root, err := s.getRootDir()
	if err != nil {
		return err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return err
	}
	dir, err := s.editorFileOpPath(root, filepath.Join(root, folder), false)
	if err != nil {
		return err
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, name := range []string{"go.mod", "main.go"} {
		if _, err := s.editorFileOpPath(root, filepath.Join(root, name), false); err != nil {
			return err
		}
	}
	for _, file := range files {
		if !file.IsDir() && strings.HasSuffix(file.Name(), ".go") {
			if _, err := s.editorFileOpPath(root, filepath.Join(dir, file.Name()), false); err != nil {
				return err
			}
		}
	}
	return nil
}

func deployPathConflict(path, dataDir string, protectParent bool) bool {
	return privateDataPathConflict(path, dataDir, "deploy", protectParent) ||
		privateDataPathConflict(path, dataDir, pkg.DirName, protectParent)
}

func privateDataPathConflict(path, dataDir, name string, protectParent bool) bool {
	if dataDir == "" {
		return false
	}
	dir := filepath.Join(dataDir, name)
	path, err := filepath.Abs(path)
	if err != nil {
		return true
	}
	dir, err = filepath.Abs(dir)
	if err != nil {
		return true
	}
	// Resolve the data directory even before the deployment directory exists.
	paths := []string{dir}
	if base, err := filepath.EvalSymlinks(filepath.Dir(dir)); err == nil {
		paths = append(paths, filepath.Join(base, name))
	}
	resolved, resolveErr := filepath.EvalSymlinks(path)
	for _, private := range paths {
		if pathWithin(path, private) || protectParent && pathWithin(private, path) {
			return true
		}
		// Detect alternate spellings of existing directories on case-insensitive
		// filesystems without treating names as case-insensitive on every host.
		if samePathAncestor(path, private) || protectParent && samePathAncestor(private, path) {
			return true
		}
		if resolveErr == nil && (samePathAncestor(resolved, private) || protectParent && samePathAncestor(private, resolved)) {
			return true
		}
	}
	return false
}

func samePathAncestor(path, ancestor string) bool {
	info, err := os.Stat(ancestor)
	if err != nil {
		return false
	}
	for {
		if candidate, err := os.Stat(path); err == nil && os.SameFile(candidate, info) {
			return true
		}
		parent := filepath.Dir(path)
		if parent == path {
			return false
		}
		path = parent
	}
}
