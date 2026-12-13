package archtest

import (
	"bufio"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

// Cross-cutting consistency guards (XC-7). Three AST rules over non-test Go files:
//
//	errorf   fmt.Errorf that formats an error operand must wrap it with %w, so errors.Is/As keep working.
//	ctxbg    context.Background()/TODO() belong in composition roots only; lower layers propagate the caller's ctx.
//	timenow  time.Now() is for wall-clock concerns only (deadlines, timeouts, log/audit stamps, rate limits);
//	         business time goes through btime.ClockState.
//	logfacade logging goes through github.com/banbox/banexg/log (zap is imported for field constructors only):
//	         zap.L()/zap.S() and the standard "log" package are forbidden.
//
// The orm test-support packages (see isTestSupport) are test code and not scanned. Composition roots (ctxRoots) are exempt from ctxbg. Every other violation must be listed in the matching
// xc7_<rule>_allowlist.txt as "<file> <count>  # reason": counts may only shrink, and stale entries must be
// removed. Regenerate counts (keeping the reasons) after a cleanup with:
//
//	UPDATE_XC7_ALLOWLIST=1 go test ./internal/archtest/ -run TestXC7

// ctxRoots lists path prefixes where creating a root context is legitimate.
var ctxRoots = []string{"main.go", "cli/", "entry/", "cmd/", "scripts/", "internal/testutil/", "internal/testenv/", "internal/archtest/"}

// excludedTrees are skipped when scanning (vendored/scratch/worktrees).
var xc7Skip = map[string]bool{".worktrees": true, "tmp": true, "_testcom": true, ".git": true, "node_modules": true, "ui": true}

type xc7Hit struct {
	File string
	Line int
}

func xc7Files(t *testing.T) []string {
	t.Helper()
	root := "../.."
	var files []string
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if xc7Skip[d.Name()] && p != root {
				return filepath.SkipDir
			}
			return nil
		}
		if strings.HasSuffix(p, ".go") && !strings.HasSuffix(p, "_test.go") {
			r, _ := filepath.Rel(root, p)
			r = filepath.ToSlash(r)
			if strings.HasPrefix(r, "orm/") && isTestSupport(path.Dir(r)) {
				return nil // orm test-support packages are test code
			}
			files = append(files, r)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return files
}

var errOperandName = regexp.MustCompile(`(?i)(^|[a-z0-9])err(or)?s?[0-9]{0,2}$|^e$|^er$`)

// isErrOperand reports whether an Errorf argument is, by naming convention, an error value.
func isErrOperand(e ast.Expr) bool {
	switch x := e.(type) {
	case *ast.Ident:
		return errOperandName.MatchString(x.Name) && x.Name != "errs" && x.Name != "errors"
	case *ast.SelectorExpr:
		return errOperandName.MatchString(x.Sel.Name) && x.Sel.Name != "Error" && x.Sel.Name != "OnError" // OnError is a policy string field
	case *ast.CallExpr:
		if s, ok := x.Fun.(*ast.SelectorExpr); ok && s.Sel.Name == "Error" && len(x.Args) == 0 {
			return true
		}
	}
	return false
}

type xc7Scan struct {
	errorf, ctxbg, timenow, logfacade []xc7Hit
}

func importName(f *ast.File, path, def string) string {
	for _, im := range f.Imports {
		p, _ := strconv.Unquote(im.Path.Value)
		if p == path {
			if im.Name != nil {
				return im.Name.Name
			}
			return def
		}
	}
	return ""
}

func scanXC7Source(fset *token.FileSet, f *ast.File, file string) xc7Scan {
	var res xc7Scan
	fmtN, ctxN, timeN := importName(f, "fmt", "fmt"), importName(f, "context", "context"), importName(f, "time", "time")
	zapN := importName(f, "go.uber.org/zap", "zap")
	if importName(f, "log", "log") != "" {
		res.logfacade = append(res.logfacade, xc7Hit{file, 1})
	}
	ast.Inspect(f, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok {
			return true
		}
		sel, ok := call.Fun.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		id, ok := sel.X.(*ast.Ident)
		if !ok {
			return true
		}
		hit := xc7Hit{file, fset.Position(call.Pos()).Line}
		switch {
		case fmtN != "" && id.Name == fmtN && sel.Sel.Name == "Errorf":
			if len(call.Args) < 2 {
				break
			}
			lit, ok := call.Args[0].(*ast.BasicLit)
			if !ok || lit.Kind != token.STRING || strings.Contains(lit.Value, "%w") {
				break
			}
			for _, a := range call.Args[1:] {
				if isErrOperand(a) {
					res.errorf = append(res.errorf, hit)
					break
				}
			}
		case zapN != "" && id.Name == zapN && (sel.Sel.Name == "L" || sel.Sel.Name == "S") && len(call.Args) == 0:
			res.logfacade = append(res.logfacade, hit)
		case ctxN != "" && id.Name == ctxN && (sel.Sel.Name == "Background" || sel.Sel.Name == "TODO"):
			res.ctxbg = append(res.ctxbg, hit)
		case timeN != "" && id.Name == timeN && sel.Sel.Name == "Now" && len(call.Args) == 0:
			res.timenow = append(res.timenow, hit)
		}
		return true
	})
	return res
}

func isCtxRoot(file string) bool {
	for _, r := range ctxRoots {
		if file == r || (strings.HasSuffix(r, "/") && strings.HasPrefix(file, r)) {
			return true
		}
	}
	return false
}

type xc7Entry struct {
	Count  int
	Reason string
}

func xc7AllowPath(rule string) string { return "xc7_" + rule + "_allowlist.txt" }

func readXC7Allow(t *testing.T, rule string) map[string]xc7Entry {
	t.Helper()
	res := map[string]xc7Entry{}
	fh, err := os.Open(xc7AllowPath(rule))
	if err != nil {
		if os.IsNotExist(err) {
			return res
		}
		t.Fatal(err)
	}
	defer fh.Close()
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		body, reason, _ := strings.Cut(line, "#")
		fields := strings.Fields(body)
		if len(fields) != 2 {
			t.Fatalf("%s: bad line %q", xc7AllowPath(rule), line)
		}
		n, err := strconv.Atoi(fields[1])
		if err != nil {
			t.Fatalf("%s: bad count in %q", xc7AllowPath(rule), line)
		}
		res[fields[0]] = xc7Entry{n, strings.TrimSpace(reason)}
	}
	return res
}

func writeXC7Allow(t *testing.T, rule, header string, cur map[string]int, old map[string]xc7Entry) {
	t.Helper()
	files := make([]string, 0, len(cur))
	for f := range cur {
		files = append(files, f)
	}
	sort.Strings(files)
	var b strings.Builder
	b.WriteString(header)
	for _, f := range files {
		reason := old[f].Reason
		if reason == "" {
			reason = "pending cleanup"
		}
		fmt.Fprintf(&b, "%s %d  # %s\n", f, cur[f], reason)
	}
	if err := os.WriteFile(xc7AllowPath(rule), []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestXC7(t *testing.T) {
	fset := token.NewFileSet()
	counts := map[string]map[string]int{"errorf": {}, "ctxbg": {}, "timenow": {}, "logfacade": {}}
	lines := map[string]map[string][]int{"errorf": {}, "ctxbg": {}, "timenow": {}, "logfacade": {}}
	for _, file := range xc7Files(t) {
		f, err := parser.ParseFile(fset, filepath.Join("../..", file), nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if isGenerated(f) {
			continue
		}
		s := scanXC7Source(fset, f, file)
		add := func(rule string, hs []xc7Hit) {
			for _, h := range hs {
				counts[rule][file]++
				lines[rule][file] = append(lines[rule][file], h.Line)
			}
		}
		add("errorf", s.errorf)
		if !isCtxRoot(file) {
			add("ctxbg", s.ctxbg)
		}
		add("timenow", s.timenow)
		add("logfacade", s.logfacade)
	}
	headers := map[string]string{
		"logfacade": "# zap.L()/zap.S() or the standard log package outside the logging facade (see xc7_test.go). Counts may only shrink.\n# Format: <file> <count>  # reason\n",
		"errorf":    "# fmt.Errorf calls that format an error operand without %w (see xc7_test.go). Counts may only shrink.\n# Format: <file> <count>  # reason\n",
		"ctxbg":     "# context.Background()/TODO() outside composition roots (see xc7_test.go). Counts may only shrink.\n# Format: <file> <count>  # reason\n",
		"timenow":   "# time.Now() call sites. Allowed only for wall-clock concerns; business time uses btime.ClockState.\n# Format: <file> <count>  # reason (why wall-clock is correct, or 'pending cleanup')\n",
	}
	update := os.Getenv("UPDATE_XC7_ALLOWLIST") != ""
	for _, rule := range []string{"errorf", "ctxbg", "timenow", "logfacade"} {
		allow := readXC7Allow(t, rule)
		if update {
			writeXC7Allow(t, rule, headers[rule], counts[rule], allow)
			continue
		}
		for file, n := range counts[rule] {
			a, ok := allow[file]
			switch {
			case !ok:
				t.Errorf("[%s] %s: %d new violation(s) at lines %v; fix them (errorf: use %%w; ctxbg: take the caller's ctx; timenow: use btime.ClockState or add a reasoned allowlist entry in %s)", rule, file, n, lines[rule][file], xc7AllowPath(rule))
			case n > a.Count:
				t.Errorf("[%s] %s: %d violations exceed allowlist %d (lines %v)", rule, file, n, a.Count, lines[rule][file])
			case n < a.Count:
				t.Errorf("[%s] %s: now %d violations, allowlist says %d; regenerate with UPDATE_XC7_ALLOWLIST=1", rule, file, n, a.Count)
			}
		}
		for file := range allow {
			if counts[rule][file] == 0 {
				t.Errorf("[%s] stale allowlist entry %s; regenerate with UPDATE_XC7_ALLOWLIST=1", rule, file)
			}
		}
	}
}

func TestXC7Detect(t *testing.T) {
	src := `package p
import ("context"; "fmt"; "log"; "time"; "go.uber.org/zap")
func f(err error, name string) {
	_ = fmt.Errorf("a %v", err)
	_ = fmt.Errorf("a %w", err)
	_ = fmt.Errorf("a %s", name)
	_ = fmt.Errorf("a %s", err.Error())
	_ = context.Background()
	_ = time.Now()
	_ = zap.L()
	_ = log.Prefix()
}
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "p.go", src, 0)
	if err != nil {
		t.Fatal(err)
	}
	s := scanXC7Source(fset, f, "p.go")
	if len(s.errorf) != 2 || len(s.ctxbg) != 1 || len(s.timenow) != 1 || len(s.logfacade) != 2 {
		t.Fatalf("got errorf=%d ctxbg=%d timenow=%d", len(s.errorf), len(s.ctxbg), len(s.timenow))
	}
}
