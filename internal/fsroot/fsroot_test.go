package fsroot

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"
)

func TestResolveConfinesPaths(t *testing.T) {
	base := t.TempDir()
	outside := t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(base, "runs"), 0o755); err != nil {
		t.Fatal(err)
	}
	root, err := Open(base)
	if err != nil {
		t.Fatal(err)
	}
	realBase := root.Dir()

	for _, ok := range []string{"runs/a.json", "new/dir/out.json", filepath.Join(base, "runs", "b.json"), filepath.Join(realBase, "runs")} {
		got, err := root.Resolve(ok)
		if err != nil || !within(realBase, got) {
			t.Errorf("Resolve(%q) = %q, %v: want a path inside the root", ok, got, err)
		}
	}
	for _, bad := range []string{"../x", "runs/../../x", filepath.Join(outside, "secret"), "/etc/passwd", "", "  "} {
		if _, err := root.Resolve(bad); err == nil {
			t.Errorf("Resolve(%q) succeeded, want a rejection", bad)
		}
	}
	// `..` is rejected even when the result stays inside
	if _, err := root.Resolve("runs/../runs/a.json"); !errors.Is(err, ErrEscape) {
		t.Errorf("an inner '..' must be rejected, got %v", err)
	}
}

func TestResolveRejectsSymlinkEscape(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks need privileges")
	}
	base, outside := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(outside, "secret"), []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(outside, filepath.Join(base, "link")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(outside, "secret"), filepath.Join(base, "filelink")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(base, filepath.Join(base, "self")); err != nil {
		t.Fatal(err)
	}
	root, err := Open(base)
	if err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{"link", "link/secret", "link/new/file", "filelink", filepath.Join(base, "link", "secret")} {
		if got, err := root.Resolve(bad); !errors.Is(err, ErrEscape) {
			t.Errorf("Resolve(%q) = %q, %v: want ErrEscape", bad, got, err)
		}
	}
	// a link that stays inside the root is fine
	if got, err := root.Resolve("self/runs/x"); err != nil || !within(root.Dir(), got) {
		t.Errorf("an inner link: %q, %v", got, err)
	}
}

func TestZeroAndUnconfinedRoots(t *testing.T) {
	var zero Root
	if _, err := zero.Resolve("a"); err == nil {
		t.Error("the zero Root must reject every path")
	}
	var nilRoot *Root
	if _, err := nilRoot.Resolve("a"); err == nil {
		t.Error("a nil Root must reject every path")
	}
	if got, err := Unconfined().Resolve("a/b"); err != nil || !filepath.IsAbs(got) {
		t.Errorf("Unconfined: %q, %v", got, err)
	}
	if Unconfined().Confined() || zero.Confined() {
		t.Error("only a directory root is confined")
	}
}

func TestRootOfSeveralDirectories(t *testing.T) {
	data, conf, other := t.TempDir(), t.TempDir(), t.TempDir()
	root, err := Open(data, conf, data)
	if err != nil {
		t.Fatal(err)
	}
	for _, ok := range []string{"a.gob", filepath.Join(conf, "x", "b.gob")} {
		if got, err := root.Resolve(ok); err != nil || got == "" {
			t.Errorf("Resolve(%q): %v", ok, err)
		}
	}
	if _, err := root.Resolve(filepath.Join(other, "c.gob")); err == nil {
		t.Error("a third directory must stay outside")
	}
	if got, _ := root.Resolve("a.gob"); filepath.Dir(got) != root.Dir() {
		t.Errorf("relative paths are taken below the first directory: %s", got)
	}
	if _, err := Open(); err == nil {
		t.Error("Open without directories must fail")
	}
}

func TestWithAddsAnOutputDirectory(t *testing.T) {
	data, out := t.TempDir(), t.TempDir()
	root, err := Open(data)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.Resolve(filepath.Join(out, "a.json")); err == nil {
		t.Fatal("output directory must be outside before With")
	}
	wider, err := root.With(out)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wider.Resolve(filepath.Join(out, "a.json")); err != nil {
		t.Errorf("With dir: %v", err)
	}
	if _, err := root.Resolve(filepath.Join(out, "a.json")); err == nil {
		t.Error("With must not widen the receiver")
	}
	if u, _ := Unconfined().With(out); !!u.Confined() && u != nil {
		t.Error("an unconfined root stays unconfined")
	}
}
