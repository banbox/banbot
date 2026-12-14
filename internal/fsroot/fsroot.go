// Package fsroot confines the file paths a run configuration names to one directory tree.
//
// A path that arrives through configuration (a replay archive, a run artifact) is resolved against a Root before
// anything opens it: relative paths are joined to the root, `..` elements and absolute paths outside the root are
// rejected, and symbolic links are resolved on the longest existing prefix so that a link inside the root cannot
// lead out of it. The engine hands a Root only to code of this module (the package is internal, and the zero Root
// rejects every path), so strategy code that assembles a configuration itself cannot widen it.
//
// Resolve checks a path early and returns its absolute, symlink-resolved form, for diagnostics and for naming a
// file. The file operations (Open, Create, OpenFile, MkdirAll, Rename, Remove, ReadFile, WriteFile) do not trust that
// check: they run through os.Root, which resolves every path element relative to a directory handle held open and
// refuses symbolic links and `..` that leave it, so replacing a directory by a link between the check and the use
// fails closed (the operation errors). A strategy compiled into the engine process can still use `os` directly:
// hosts must restrict `os`, `syscall` and the like as well (bandoc strat_custom).
package fsroot

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

// Root is a set of directory trees that paths are confined to; a relative path is taken below the first one. The
// zero value rejects every path.
type Root struct {
	dirs []dir // empty = zero
	open bool  // Unconfined
}

// dir is one confinement directory: the symlink-free absolute path, the absolute path as given (a path below
// either spelling belongs to it) and the handle that does the file operations.
type dir struct {
	real, given string
	root        *os.Root
}

// ErrEscape is wrapped by every rejection of a path that leaves the root.
var ErrEscape = errors.New("path escapes the data directory")

// Open returns a Root for existing directories (duplicates are dropped), holding each open. The first is the base
// of relative paths. Close releases the handles (a Root that is dropped releases them when it is collected).
func Open(dirs ...string) (*Root, error) {
	r := &Root{}
	for _, d := range dirs {
		if strings.TrimSpace(d) == "" {
			_ = r.Close()
			return nil, errors.New("fsroot: empty directory")
		}
		abs, err := filepath.Abs(d)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		real, err := filepath.EvalSymlinks(abs)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		if slices.ContainsFunc(r.dirs, func(x dir) bool { return x.real == real }) {
			continue
		}
		handle, err := os.OpenRoot(real)
		if err != nil {
			_ = r.Close()
			return nil, err
		}
		r.dirs = append(r.dirs, dir{real: real, given: abs, root: handle})
	}
	if len(r.dirs) == 0 {
		return nil, errors.New("fsroot: no directory")
	}
	return r, nil
}

// Close releases the directory handles of a confined Root.
func (r *Root) Close() error {
	if r == nil {
		return nil
	}
	var err error
	for _, d := range r.dirs {
		err = errors.Join(err, d.root.Close())
	}
	return err
}

// With returns a Root that also admits the existing directory extra (an output directory the host chose, not the
// configuration). An unconfined root stays unconfined; a nil or zero root becomes a root of dir alone.
func (r *Root) With(extra string) (*Root, error) {
	if r != nil && r.open {
		return r, nil
	}
	var dirs []string
	if r != nil {
		for _, d := range r.dirs {
			dirs = append(dirs, d.real)
		}
	}
	return Open(append(dirs, extra)...)
}

// Unconfined is the root of an operator-run process whose configuration is trusted (the command line): paths are
// made absolute and cleaned but not restricted. Only engine code can call it.
func Unconfined() *Root { return &Root{open: true} }

// Confined reports whether r restricts paths (false for the zero Root, which rejects them all, and for Unconfined).
func (r *Root) Confined() bool { return r != nil && len(r.dirs) > 0 }

// Dir is the first confinement directory, "" when r is not confined.
func (r *Root) Dir() string {
	if r == nil || len(r.dirs) == 0 {
		return ""
	}
	return r.dirs[0].real
}

// Resolve returns the absolute, symlink-resolved path of p inside the root.
func (r *Root) Resolve(p string) (string, error) {
	if r == nil || len(r.dirs) == 0 && !r.open {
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
		full = filepath.Join(r.dirs[0].real, p)
	}
	full = filepath.Clean(full)
	real, err := resolveExisting(full)
	if err != nil {
		return "", err
	}
	if !slices.ContainsFunc(r.dirs, func(d dir) bool { return within(d.real, real) }) {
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

// locate maps p to the directory handle that holds it and the path below that handle. A relative path is taken
// below the first directory; an absolute one must lie below one of them (by either spelling of it). `..`
// elements are rejected here; links are refused by the handle itself when the operation runs.
func (r *Root) locate(p string) (*os.Root, string, error) {
	if r == nil || len(r.dirs) == 0 {
		return nil, "", fmt.Errorf("fsroot: file access %q needs a data directory root provided by the host", p)
	}
	if strings.TrimSpace(p) == "" {
		return nil, "", errors.New("fsroot: empty path")
	}
	for _, elem := range strings.FieldsFunc(p, func(c rune) bool { return c == '/' || c == filepath.Separator }) {
		if elem == ".." {
			return nil, "", fmt.Errorf("fsroot: %q contains '..': %w", p, ErrEscape)
		}
	}
	if !filepath.IsAbs(p) {
		return r.dirs[0].root, filepath.Clean(p), nil
	}
	clean := filepath.Clean(p)
	for _, d := range r.dirs {
		for _, base := range []string{d.real, d.given} {
			if rel, err := filepath.Rel(base, clean); err == nil && rel != ".." && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
				return d.root, rel, nil
			}
		}
	}
	return nil, "", fmt.Errorf("fsroot: %q is outside the data directory: %w", p, ErrEscape)
}

// absolute is the path of an unconfined root: absolute and cleaned.
func (r *Root) absolute(p string) (string, bool, error) {
	if r == nil || !r.open {
		return "", false, nil
	}
	abs, err := filepath.Abs(p)
	return abs, true, err
}

// Open opens p for reading.
func (r *Root) Open(p string) (*os.File, error) { return r.OpenFile(p, os.O_RDONLY, 0) }

// Create creates or truncates p for writing (mode 0666 before umask, as os.Create).
func (r *Root) Create(p string) (*os.File, error) {
	return r.OpenFile(p, os.O_RDWR|os.O_CREATE|os.O_TRUNC, 0o666)
}

// OpenFile is os.OpenFile confined to the root.
func (r *Root) OpenFile(p string, flag int, perm os.FileMode) (*os.File, error) {
	if abs, open, err := r.absolute(p); open || err != nil {
		if err != nil {
			return nil, err
		}
		return os.OpenFile(abs, flag, perm)
	}
	root, rel, err := r.locate(p)
	if err != nil {
		return nil, err
	}
	return root.OpenFile(rel, flag, perm)
}

// MkdirAll is os.MkdirAll confined to the root.
func (r *Root) MkdirAll(p string, perm os.FileMode) error {
	if abs, open, err := r.absolute(p); open || err != nil {
		if err != nil {
			return err
		}
		return os.MkdirAll(abs, perm)
	}
	root, rel, err := r.locate(p)
	if err != nil {
		return err
	}
	return root.MkdirAll(rel, perm)
}

// Remove is os.Remove confined to the root.
func (r *Root) Remove(p string) error {
	if abs, open, err := r.absolute(p); open || err != nil {
		if err != nil {
			return err
		}
		return os.Remove(abs)
	}
	root, rel, err := r.locate(p)
	if err != nil {
		return err
	}
	return root.Remove(rel)
}

// Rename is os.Rename of two paths of the same directory of the root.
func (r *Root) Rename(from, to string) error {
	if absFrom, open, err := r.absolute(from); open || err != nil {
		if err != nil {
			return err
		}
		absTo, err := filepath.Abs(to)
		if err != nil {
			return err
		}
		return os.Rename(absFrom, absTo)
	}
	fromRoot, fromRel, err := r.locate(from)
	if err != nil {
		return err
	}
	toRoot, toRel, err := r.locate(to)
	if err != nil {
		return err
	}
	if fromRoot != toRoot {
		return fmt.Errorf("fsroot: cannot rename %q to %q across data directories", from, to)
	}
	return fromRoot.Rename(fromRel, toRel)
}

// ReadFile reads p whole.
func (r *Root) ReadFile(p string) ([]byte, error) {
	f, err := r.Open(p)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return io.ReadAll(f)
}

// Grant is the opaque form of a Root that configuration structs carry (runner.InputConfig.Files, input.Chunk.Files).
// It has no methods: a configuration value reachable by strategy code exposes no file operation. Engine code gets
// the Root back with RootOf; the zero Grant grants nothing. Strategy code cannot import this package, so it can
// neither build a non-zero Grant nor unwrap one.
type Grant struct{ root *Root }

// GrantOf wraps r for storage in a configuration.
func GrantOf(r *Root) Grant { return Grant{root: r} }

// UnconfinedGrant is GrantOf(Unconfined()).
func UnconfinedGrant() Grant { return Grant{root: Unconfined()} }

// RootOf returns the Root of g, nil for the zero Grant (a nil Root rejects every path).
func RootOf(g Grant) *Root { return g.root }
