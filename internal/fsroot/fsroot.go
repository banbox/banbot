// Package fsroot confines the file paths a run configuration names to one directory tree.
//
// A path that arrives through configuration (a replay archive, a run artifact) is resolved against a Root before
// anything opens it: relative paths are joined to the root, `..` elements and absolute paths outside the root are
// rejected, and symbolic links are resolved on the longest existing prefix so that a link inside the root cannot
// lead out of it. The engine hands a Root only to code of this module (the package is internal, and the zero Root
// rejects every path), so strategy code that assembles a configuration itself cannot widen it.
//
// Resolve checks a path; it does not hold the directory open, so it cannot stop a process that is able to
// create symbolic links inside the root between the check and the open. Strategy code in the engine process can
// do that through the `os` package: hosts must restrict `os`, `syscall` and the like as well (bandoc strat_custom).
package fsroot

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Root is a set of directory trees that paths are confined to; a relative path is taken below the first one. The
// zero value rejects every path.
type Root struct {
	bases []string // absolute, symlink-free; empty = zero
	open  bool     // Unconfined
}

// ErrEscape is wrapped by every rejection of a path that leaves the root.
var ErrEscape = errors.New("path escapes the data directory")

// Open returns a Root for existing directories (duplicates are dropped). The first is the base of relative paths.
func Open(dirs ...string) (*Root, error) {
	r := &Root{}
	for _, dir := range dirs {
		if strings.TrimSpace(dir) == "" {
			return nil, errors.New("fsroot: empty directory")
		}
		abs, err := filepath.Abs(dir)
		if err != nil {
			return nil, err
		}
		real, err := filepath.EvalSymlinks(abs)
		if err != nil {
			return nil, err
		}
		info, err := os.Stat(real)
		if err != nil {
			return nil, err
		}
		if !info.IsDir() {
			return nil, fmt.Errorf("fsroot: %s is not a directory", dir)
		}
		if !slices.Contains(r.bases, real) {
			r.bases = append(r.bases, real)
		}
	}
	if len(r.bases) == 0 {
		return nil, errors.New("fsroot: no directory")
	}
	return r, nil
}

// With returns a Root that also admits the existing directory dir (an output directory the host chose, not the
// configuration). An unconfined root stays unconfined; a nil or zero root becomes a root of dir alone.
func (r *Root) With(dir string) (*Root, error) {
	if r != nil && r.open {
		return r, nil
	}
	var dirs []string
	if r != nil {
		dirs = append(dirs, r.bases...)
	}
	return Open(append(dirs, dir)...)
}

// Unconfined is the root of an operator-run process whose configuration is trusted (the command line): paths are
// made absolute and cleaned but not restricted. Only engine code can call it.
func Unconfined() *Root { return &Root{open: true} }

// Confined reports whether r restricts paths (false for the zero Root, which rejects them all, and for Unconfined).
func (r *Root) Confined() bool { return r != nil && len(r.bases) > 0 }

// Dir is the first confinement directory, "" when r is not confined.
func (r *Root) Dir() string {
	if r == nil || len(r.bases) == 0 {
		return ""
	}
	return r.bases[0]
}

// Resolve returns the absolute, symlink-resolved path of p inside the root.
func (r *Root) Resolve(p string) (string, error) {
	if r == nil || len(r.bases) == 0 && !r.open {
		return "", fmt.Errorf("fsroot: file access %q needs a data directory root provided by the host", p)
	}
	if strings.TrimSpace(p) == "" {
		return "", errors.New("fsroot: empty path")
	}
	if r.open {
		return filepath.Abs(p)
	}
	for _, elem := range strings.FieldsFunc(p, func(c rune) bool { return c == '/' || c == filepath.Separator }) {
		if elem == ".." {
			return "", fmt.Errorf("fsroot: %q contains '..': %w", p, ErrEscape)
		}
	}
	full := p
	if !filepath.IsAbs(p) {
		full = filepath.Join(r.bases[0], p)
	}
	full = filepath.Clean(full)
	real, err := resolveExisting(full)
	if err != nil {
		return "", err
	}
	if !slices.ContainsFunc(r.bases, func(base string) bool { return within(base, real) }) {
		return "", fmt.Errorf("fsroot: %q resolves outside the data directory: %w", p, ErrEscape)
	}
	return real, nil
}

// resolveExisting resolves the symbolic links of the longest existing prefix of path and appends the rest.
func resolveExisting(path string) (string, error) {
	rest := ""
	cur := path
	for {
		real, err := filepath.EvalSymlinks(cur)
		if err == nil {
			return filepath.Join(real, rest), nil
		}
		if !errors.Is(err, os.ErrNotExist) {
			return "", err
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return "", err
		}
		rest = filepath.Join(filepath.Base(cur), rest)
		cur = parent
	}
}

func within(base, path string) bool {
	rel, err := filepath.Rel(base, path)
	return err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}
