package editor

import (
	"errors"
	"os"
	"path/filepath"
	"strings"

	workspacetask "github.com/banbox/banbot/web/workspace/task"
)

// OpPath validates path for a file operation below root: it must stay inside root, outside the private
// directories (protectParent also protects their parents) and free of symbolic links.
func (p *Project) OpPath(root, path string, protectParent bool) (string, error) {
	rel, err := filepath.Rel(root, path)
	if err != nil || !filepath.IsLocal(rel) {
		return "", &Error{Status: 400, Message: "path escapes root dir"}
	}
	if p.privateConflict(path, protectParent) {
		return "", &Error{Status: 403, Message: "managed deployment files are private"}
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
			return "", &Error{Status: 403, Message: "file operations require paths without symbolic links"}
		}
	}
	return path, nil
}

func (p *Project) checkCopyPaths(root, src, dst string) error {
	return filepath.WalkDir(src, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if entry.Type()&os.ModeSymlink != 0 {
			return &Error{Status: 403, Message: "file operations require paths without symbolic links"}
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		_, err = p.OpPath(root, filepath.Join(dst, rel), true)
		return err
	})
}

func (p *Project) checkNewStrategyPaths(folder string) error {
	root, err := p.RootDir()
	if err != nil {
		return err
	}
	root, err = filepath.EvalSymlinks(root)
	if err != nil {
		return err
	}
	dir, err := p.OpPath(root, filepath.Join(root, folder), false)
	if err != nil {
		return err
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, name := range []string{"go.mod", "main.go"} {
		if _, err := p.OpPath(root, filepath.Join(root, name), false); err != nil {
			return err
		}
	}
	for _, file := range files {
		if !file.IsDir() && strings.HasSuffix(file.Name(), ".go") {
			if _, err := p.OpPath(root, filepath.Join(dir, file.Name()), false); err != nil {
				return err
			}
		}
	}
	return nil
}

// InPrivateDir reports whether path is inside one of the private data directories.
func (p *Project) InPrivateDir(path string) bool { return p.privateConflict(path, false) }

func (p *Project) privateConflict(path string, protectParent bool) bool {
	return PrivateConflict(path, p.dataDir(), protectParent, p.PrivateDirs...)
}

// PrivateConflict reports whether path is, lies inside (or with protectParent contains) a private directory
// named in names below dataDir.
func PrivateConflict(path, dataDir string, protectParent bool, names ...string) bool {
	for _, name := range names {
		if privateDataPathConflict(path, dataDir, name, protectParent) {
			return true
		}
	}
	return false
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
		if workspacetask.PathWithin(path, private) || protectParent && workspacetask.PathWithin(private, path) {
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
