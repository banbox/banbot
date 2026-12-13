package archtest

import (
	"bufio"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// Clone-family guard (XC-12). Every non-test, non-generated Go file is parsed and each run of 1..cloneMaxStmts
// consecutive statements in a block is fingerprinted after normalisation: local identifiers collapse to "I",
// literals to their kind, while selector names (method/field/package members) are kept, so renamed copies
// match but calls to different APIs do not. A fingerprint is a clone candidate when its span is at least
// cloneMinLines lines and cloneMinNodes AST nodes. Hits are grouped per fingerprint, collapsed to the set of
// enclosing functions ("file:Func"), and runs that nest inside a larger run with the same function set are
// folded away, giving a "family". Every family must be listed in clone_allowlist.txt as
//
//	<file>:<Func> | <file>:<Func> [| ...]  # reason (why it is intentionally not merged)
//
// The list may only shrink: a new family fails, and an entry whose family no longer exists is stale and must
// be removed. Print the ranked list of current families with:
//
//	CLONES_REPORT=1 go test ./internal/archtest/ -run TestCloneFamilies -v
const (
	cloneMaxStmts = 4
	cloneMinLines = 15
	cloneMinNodes = 70
)

const cloneAllowlist = "clone_allowlist.txt"

type cloneHit struct {
	File       string
	Func       string
	Start, End int
}

func (h cloneHit) loc() string { return h.File + ":" + h.Func }

type cloneFamily struct {
	Key   string
	Hits  []cloneHit
	Lines int
}

// cloneNorm serialises a node into a normalised token stream and counts nodes.
type cloneNorm struct {
	b strings.Builder
	n int
}

func (c *cloneNorm) walk(n ast.Node) {
	if n == nil {
		return
	}
	switch x := n.(type) {
	case *ast.Ident:
		c.n++
		c.b.WriteString("I;")
		return
	case *ast.BasicLit:
		c.n++
		c.b.WriteString("L" + x.Kind.String() + ";")
		return
	case *ast.SelectorExpr:
		c.n++
		c.b.WriteString("S(")
		c.walk(x.X)
		c.b.WriteString("." + x.Sel.Name + ")")
		return
	case *ast.CommentGroup, *ast.Comment:
		return
	}
	c.n++
	fmt.Fprintf(&c.b, "%T(", n)
	ast.Inspect(n, func(ch ast.Node) bool {
		if ch == nil || ch == n {
			return ch == n
		}
		c.walk(ch)
		return false
	})
	c.b.WriteString(")")
}

func isGeneratedGo(src []byte) bool {
	head := string(src)
	if len(head) > 600 {
		head = head[:600]
	}
	return strings.Contains(head, "Code generated") && strings.Contains(head, "DO NOT EDIT")
}

func funcDisplayName(fd *ast.FuncDecl) string {
	if fd.Recv != nil && len(fd.Recv.List) > 0 {
		t := fd.Recv.List[0].Type
		if s, ok := t.(*ast.StarExpr); ok {
			t = s.X
		}
		if ix, ok := t.(*ast.IndexExpr); ok {
			t = ix.X
		}
		if id, ok := t.(*ast.Ident); ok {
			return id.Name + "." + fd.Name.Name
		}
	}
	return fd.Name.Name
}

// scanClones fingerprints one parsed file and appends hits keyed by fingerprint.
func scanClones(fset *token.FileSet, f *ast.File, file string, out map[string][]cloneHit) {
	for _, d := range f.Decls {
		fd, ok := d.(*ast.FuncDecl)
		if !ok || fd.Body == nil {
			continue
		}
		fn := funcDisplayName(fd)
		ast.Inspect(fd.Body, func(n ast.Node) bool {
			var list []ast.Stmt
			switch x := n.(type) {
			case *ast.BlockStmt:
				list = x.List
			case *ast.CaseClause:
				list = x.Body
			case *ast.CommClause:
				list = x.Body
			default:
				return true
			}
			fps := make([]string, len(list))
			nodes := make([]int, len(list))
			for i, s := range list {
				var c cloneNorm
				c.walk(s)
				fps[i], nodes[i] = c.b.String(), c.n
			}
			for i := range list {
				total := 0
				var sb strings.Builder
				for j := i; j < len(list) && j-i < cloneMaxStmts; j++ {
					sb.WriteString(fps[j])
					sb.WriteString("|")
					total += nodes[j]
					st, en := fset.Position(list[i].Pos()).Line, fset.Position(list[j].End()).Line
					if en-st+1 < cloneMinLines || total < cloneMinNodes {
						continue
					}
					sum := sha1.Sum([]byte(sb.String()))
					key := hex.EncodeToString(sum[:8])
					out[key] = append(out[key], cloneHit{file, fn, st, en})
				}
			}
			return true
		})
	}
}

// cloneFamilies groups fingerprints into function-set families and folds nested runs.
func cloneFamilies(fp map[string][]cloneHit) []cloneFamily {
	best := map[string]*cloneFamily{}
	for _, hits := range fp {
		// distinct, non-overlapping hits only
		sort.Slice(hits, func(a, b int) bool {
			if hits[a].File != hits[b].File {
				return hits[a].File < hits[b].File
			}
			return hits[a].Start < hits[b].Start
		})
		var uniq []cloneHit
		for _, h := range hits {
			if n := len(uniq); n > 0 && uniq[n-1].File == h.File && uniq[n-1].End >= h.Start {
				continue
			}
			uniq = append(uniq, h)
		}
		if len(uniq) < 2 {
			continue
		}
		locs := make([]string, len(uniq))
		for i, h := range uniq {
			locs[i] = h.loc()
		}
		sort.Strings(locs)
		key := strings.Join(locs, " | ")
		lines := uniq[0].End - uniq[0].Start + 1
		if cur := best[key]; cur == nil || lines > cur.Lines {
			best[key] = &cloneFamily{Key: key, Hits: uniq, Lines: lines}
		}
	}
	res := make([]cloneFamily, 0, len(best))
	for _, f := range best {
		res = append(res, *f)
	}
	sort.Slice(res, func(i, j int) bool {
		si, sj := res[i].Lines*(len(res[i].Hits)-1), res[j].Lines*(len(res[j].Hits)-1)
		if si != sj {
			return si > sj
		}
		return res[i].Key < res[j].Key
	})
	return res
}

func scanRepoClones(t *testing.T) []cloneFamily {
	t.Helper()
	fp := map[string][]cloneHit{}
	fset := token.NewFileSet()
	for _, file := range xc7Files(t) {
		src, err := os.ReadFile(filepath.Join("../..", file))
		if err != nil {
			t.Fatal(err)
		}
		if isGeneratedGo(src) {
			continue
		}
		f, err := parser.ParseFile(fset, file, src, 0)
		if err != nil {
			t.Fatal(err)
		}
		scanClones(fset, f, file, fp)
	}
	return cloneFamilies(fp)
}

func loadCloneAllowlist(t *testing.T) map[string]string {
	t.Helper()
	fh, err := os.Open(cloneAllowlist)
	if err != nil {
		t.Fatal(err)
	}
	defer fh.Close()
	res := map[string]string{}
	sc := bufio.NewScanner(fh)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, reason, _ := strings.Cut(line, "#")
		locs := strings.Split(strings.TrimSpace(key), "|")
		for i := range locs {
			locs[i] = strings.TrimSpace(locs[i])
		}
		sort.Strings(locs)
		res[strings.Join(locs, " | ")] = strings.TrimSpace(reason)
	}
	return res
}

func TestCloneFamilies(t *testing.T) {
	fams := cloneFamilies2(scanRepoClones(t))
	if os.Getenv("CLONES_REPORT") != "" {
		for i, f := range fams {
			var sb strings.Builder
			for _, h := range f.Hits {
				fmt.Fprintf(&sb, " %s:%d-%d(%s)", h.File, h.Start, h.End, h.Func)
			}
			fmt.Printf("%3d. lines=%d x%d%s\n", i+1, f.Lines, len(f.Hits), sb.String())
		}
	}
	allow := loadCloneAllowlist(t)
	seen := map[string]bool{}
	for _, f := range fams {
		seen[f.Key] = true
		if _, ok := allow[f.Key]; !ok {
			t.Errorf("new clone family (%d lines): %s\n  merge into one helper, or list it in %s with a reason", f.Lines, f.Key, cloneAllowlist)
		}
	}
	for k := range allow {
		if !seen[k] {
			t.Errorf("stale %s entry (family no longer exists): %s", cloneAllowlist, k)
		}
	}
}

// cloneFamilies2 is the identity hook kept for readability of TestCloneFamilies.
func cloneFamilies2(f []cloneFamily) []cloneFamily { return f }
