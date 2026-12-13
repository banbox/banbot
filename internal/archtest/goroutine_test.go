package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// Goroutine guard: every background goroutine starts through internal/goroutine (Go for owned work, Detached for
// best-effort or ownerless work), so a panic is recovered, logged with the goroutine name and stack, and reported to
// the owner of the run instead of killing a live process silently or vanishing. A bare `go` statement is allowed
// only in tests, the launcher package itself and test-support packages, or with a reasoned entry in
// xc7_goroutine_allowlist.txt ("<file> <count>  # reason"). Counts may only shrink; regenerate (keeping reasons)
// after a cleanup with:
//
//	UPDATE_XC7_ALLOWLIST=1 go test ./internal/archtest/ -run TestGoroutineLauncher

func goroutineExempt(file string) bool {
	return strings.HasPrefix(file, "internal/goroutine/") || strings.HasPrefix(file, "internal/testenv/") ||
		strings.HasPrefix(file, "internal/testutil/") || strings.HasPrefix(file, "internal/archtest/")
}

func bareGoLines(fset *token.FileSet, f *ast.File) []int {
	var lines []int
	ast.Inspect(f, func(n ast.Node) bool {
		if g, ok := n.(*ast.GoStmt); ok {
			lines = append(lines, fset.Position(g.Pos()).Line)
		}
		return true
	})
	return lines
}

func TestGoroutineLauncher(t *testing.T) {
	fset := token.NewFileSet()
	counts := map[string]int{}
	lines := map[string][]int{}
	for _, file := range xc7Files(t) {
		if goroutineExempt(file) {
			continue
		}
		f, err := parser.ParseFile(fset, filepath.Join("../..", file), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if isGenerated(f) {
			continue
		}
		if ls := bareGoLines(fset, f); len(ls) > 0 {
			counts[file], lines[file] = len(ls), ls
		}
	}
	allow := readXC7Allow(t, "goroutine")
	if os.Getenv("UPDATE_XC7_ALLOWLIST") != "" {
		writeXC7Allow(t, "goroutine", "# Bare `go` statements outside internal/goroutine (see goroutine_test.go). Counts may only shrink.\n# Format: <file> <count>  # reason\n", counts, allow)
		return
	}
	for file, n := range counts {
		a, ok := allow[file]
		switch {
		case !ok:
			t.Errorf("%s: %d bare go statement(s) at lines %v; start them with goroutine.Go/Detached (internal/goroutine) or add a reasoned allowlist entry", file, n, lines[file])
		case n > a.Count:
			t.Errorf("%s: %d bare go statements exceed allowlist %d (lines %v)", file, n, a.Count, lines[file])
		case n < a.Count:
			t.Errorf("%s: now %d bare go statements, allowlist says %d; regenerate with UPDATE_XC7_ALLOWLIST=1", file, n, a.Count)
		case a.Reason == "" || strings.Contains(a.Reason, "pending"):
			t.Errorf("%s: allowlist entry needs a precise reason", file)
		}
	}
	for file := range allow {
		if counts[file] == 0 {
			t.Errorf("stale allowlist entry %s; regenerate with UPDATE_XC7_ALLOWLIST=1", file)
		}
	}
}

func TestGoroutineDetect(t *testing.T) {
	src := "package p\nfunc f() { go func() {}(); go f() }\n"
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "p.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := len(bareGoLines(fset, f)); got != 2 {
		t.Fatalf("bare go statements = %d, want 2", got)
	}
}
