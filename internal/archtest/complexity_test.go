package archtest

import (
	"bufio"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// Cyclomatic-complexity guard (XC-6). Every non-test function is counted the way gocyclo does (1 + if,
// for, range, non-default case/select-case, && and ||; function literals count toward their enclosing
// declaration). A function above complexityLimit must be listed in complexity_allowlist.txt as
//
//	<file> <Func> <ceiling>  # reason
//
// where <Func> is the receiver-qualified name. Ceilings may only fall: a function that grows past its
// ceiling fails, and an entry whose function fell to the limit or below (or no longer exists) is stale and
// must be removed. New code is therefore held to the limit; the allowlist is the shrinking backlog.
// Regenerate (keeping reasons, adding a default reason for new entries) after a cleanup with:
//
//	UPDATE_COMPLEXITY_ALLOWLIST=1 go test ./internal/archtest/ -run TestComplexity
const complexityLimit = 40

const complexityAllowlist = "complexity_allowlist.txt"

// Trees other agents are restructuring or that still await their split get a pending-cleanup reason.
var complexityPendingTrees = []string{"orm/", "strat/", "factor/", "biz/", "execution/account/", "execution/store/", "exg/"}

type funcComplexity struct {
	File string
	Name string
	N    int
}

func (f funcComplexity) key() string { return f.File + " " + f.Name }

// cyclomatic counts a function declaration like gocyclo.
func cyclomatic(fn *ast.FuncDecl) int {
	n := 1
	ast.Inspect(fn, func(node ast.Node) bool {
		switch x := node.(type) {
		case *ast.IfStmt, *ast.ForStmt, *ast.RangeStmt:
			n++
		case *ast.CaseClause:
			if x.List != nil {
				n++
			}
		case *ast.CommClause:
			if x.Comm != nil {
				n++
			}
		case *ast.BinaryExpr:
			if x.Op == token.LAND || x.Op == token.LOR {
				n++
			}
		}
		return true
	})
	return n
}

func funcName(fn *ast.FuncDecl) string {
	if fn.Recv == nil || len(fn.Recv.List) == 0 {
		return fn.Name.Name
	}
	expr := fn.Recv.List[0].Type
	if star, ok := expr.(*ast.StarExpr); ok {
		expr = star.X
	}
	if idx, ok := expr.(*ast.IndexExpr); ok {
		expr = idx.X
	}
	if idx, ok := expr.(*ast.IndexListExpr); ok {
		expr = idx.X
	}
	if id, ok := expr.(*ast.Ident); ok {
		return id.Name + "." + fn.Name.Name
	}
	return fn.Name.Name
}

// scanComplexity measures every function above the limit.
func scanComplexity(t *testing.T) []funcComplexity {
	t.Helper()
	var result []funcComplexity
	for _, file := range xc7Files(t) {
		fset := token.NewFileSet()
		f, err := parser.ParseFile(fset, "../../"+file, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		for _, decl := range f.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			if n := cyclomatic(fn); n > complexityLimit {
				result = append(result, funcComplexity{file, funcName(fn), n})
			}
		}
	}
	sort.Slice(result, func(i, j int) bool { return result[i].key() < result[j].key() })
	return result
}

type complexityEntry struct {
	ceiling int
	reason  string
}

func readComplexityAllowlist(t *testing.T) map[string]complexityEntry {
	t.Helper()
	entries := map[string]complexityEntry{}
	f, err := os.Open(complexityAllowlist)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		body, reason, _ := strings.Cut(line, "#")
		fields := strings.Fields(body)
		if len(fields) != 3 {
			t.Fatalf("bad complexity allowlist line %q (want: <file> <Func> <ceiling>  # reason)", line)
		}
		n, err := strconv.Atoi(fields[2])
		if err != nil {
			t.Fatalf("bad ceiling in %q: %v", line, err)
		}
		entries[fields[0]+" "+fields[1]] = complexityEntry{n, strings.TrimSpace(reason)}
	}
	return entries
}

func defaultComplexityReason(file string) string {
	for _, tree := range complexityPendingTrees {
		if strings.HasPrefix(file, tree) {
			return "pending cleanup: tree is being restructured, split after its package work lands"
		}
	}
	return "backlog: sequential validation/normalisation; split into named stages when next touched"
}

func writeComplexityAllowlist(t *testing.T, found []funcComplexity, old map[string]complexityEntry) {
	t.Helper()
	var b strings.Builder
	b.WriteString("# Functions above the cyclomatic limit (see complexity_test.go). Ceilings only fall.\n")
	b.WriteString("# Format: <file> <Func> <ceiling>  # reason\n")
	for _, fc := range found {
		reason := old[fc.key()].reason
		if reason == "" {
			reason = defaultComplexityReason(fc.File)
		}
		fmt.Fprintf(&b, "%s %s %d  # %s\n", fc.File, fc.Name, fc.N, reason)
	}
	if err := os.WriteFile(complexityAllowlist, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestComplexity(t *testing.T) {
	found := scanComplexity(t)
	allow := readComplexityAllowlist(t)
	if os.Getenv("UPDATE_COMPLEXITY_ALLOWLIST") != "" {
		writeComplexityAllowlist(t, found, allow)
		return
	}
	seen := map[string]bool{}
	for _, fc := range found {
		seen[fc.key()] = true
		entry, ok := allow[fc.key()]
		switch {
		case !ok:
			t.Errorf("%s %s has cyclomatic complexity %d (limit %d): split it into named stages, or justify it in %s", fc.File, fc.Name, fc.N, complexityLimit, complexityAllowlist)
		case fc.N > entry.ceiling:
			t.Errorf("%s %s grew to %d (allowlisted ceiling %d): complexity may only shrink", fc.File, fc.Name, fc.N, entry.ceiling)
		case entry.reason == "":
			t.Errorf("%s %s allowlist entry needs a reason", fc.File, fc.Name)
		}
	}
	for key, entry := range allow {
		if !seen[key] {
			t.Errorf("stale allowlist entry %q (ceiling %d): the function is now within the limit or gone; regenerate with UPDATE_COMPLEXITY_ALLOWLIST=1", key, entry.ceiling)
		}
	}
}

// TestCyclomaticCount pins the counting rules to gocyclo's.
func TestCyclomaticCount(t *testing.T) {
	src := `package p
func f(a, b int, ch chan int) int {
	if a > 0 && b > 0 || a < 0 { // if +1, && +1, || +1
		return 1
	}
	for i := 0; i < a; i++ { // +1
	}
	for range ch { // +1
	}
	switch a {
	case 1, 2: // +1
	case 3: // +1
	default: // free
	}
	select {
	case <-ch: // +1
	default: // free
	}
	_ = func() bool { return a > 0 && b > 0 }() // literal counts: && +1
	return 0
}`
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, "x.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	if got := cyclomatic(file.Decls[0].(*ast.FuncDecl)); got != 10 {
		t.Fatalf("cyclomatic = %d, want 10", got)
	}
}
