package archtest

import (
	"bufio"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

// The globals guard keeps package-level mutable state from growing. A package
// level var is "mutable state" when it is declared with a map, sync.Map,
// sync.* or atomic.* type, or is assigned / incremented / address-taken /
// mutated through a mutating method inside a function body. Err* sentinels,
// blank vars and generated files are ignored.
//
// globals_allowlist.txt holds the current set, grouped by package. New entries
// fail the test, and entries that no longer exist must be deleted. Regenerate
// after intentionally changing it with:
//
//	UPDATE_GLOBALS_ALLOWLIST=1 go test ./internal/archtest/ -run TestGlobals

const allowlistFile = "globals_allowlist.txt"

// mutatingMethods are method names that count as a mutation of the receiver var.
var mutatingMethods = map[string]bool{
	"Store": true, "Swap": true, "CompareAndSwap": true, "Add": true, "Set": true,
	"Delete": true, "Lock": true, "Unlock": true, "RLock": true, "RUnlock": true,
	"Put": true, "Register": true, "Append": true, "Clear": true, "Reset": true,
	"LoadOrStore": true, "LoadAndDelete": true, "Do": true, "Inc": true, "Dec": true,
	"Push": true, "Pop": true, "Remove": true, "Close": true,
}

type pkgDir struct {
	ImportPath string
	Dir        string
	GoFiles    []string
}

func listPkgDirs(t *testing.T) []pkgDir {
	t.Helper()
	cmd := exec.Command("go", "list", "-e", "-json=ImportPath,Dir,GoFiles", "./...")
	cmd.Dir = "../.."
	out, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	var res []pkgDir
	dec := json.NewDecoder(strings.NewReader(string(out)))
	for {
		var p pkgDir
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			t.Fatal(err)
		}
		res = append(res, p)
	}
	return res
}

func isGenerated(f *ast.File) bool {
	for _, cg := range f.Comments {
		if cg.Pos() > f.Package {
			break
		}
		for _, c := range cg.List {
			if strings.HasPrefix(c.Text, "// Code generated") && strings.Contains(c.Text, "DO NOT EDIT") {
				return true
			}
		}
	}
	return false
}

// typeKind classifies a declared type expression as state-bearing ("" if not).
func typeKind(e ast.Expr) string {
	switch x := e.(type) {
	case *ast.MapType:
		return "map"
	case *ast.StarExpr:
		return typeKind(x.X)
	case *ast.IndexExpr:
		return typeKind(x.X)
	case *ast.IndexListExpr:
		return typeKind(x.X)
	case *ast.SelectorExpr:
		if id, ok := x.X.(*ast.Ident); ok {
			switch id.Name {
			case "sync":
				return "sync." + x.Sel.Name
			case "atomic":
				return "atomic." + x.Sel.Name
			}
		}
	case *ast.CompositeLit:
		return typeKind(x.Type)
	case *ast.CallExpr:
		if id, ok := x.Fun.(*ast.Ident); ok && (id.Name == "make" || id.Name == "new") && len(x.Args) > 0 {
			return typeKind(x.Args[0])
		}
		return typeKind(x.Fun)
	case *ast.UnaryExpr:
		return typeKind(x.X)
	}
	return ""
}

func rootIdent(e ast.Expr) string {
	for {
		switch x := e.(type) {
		case *ast.Ident:
			return x.Name
		case *ast.SelectorExpr:
			e = x.X
		case *ast.IndexExpr:
			e = x.X
		case *ast.IndexListExpr:
			e = x.X
		case *ast.StarExpr:
			e = x.X
		case *ast.ParenExpr:
			e = x.X
		default:
			return ""
		}
	}
}

// localNames collects the names declared inside a function (params, results,
// :=, var, range vars) so that mutations of shadowing locals are ignored.
func localNames(fn *ast.FuncDecl) map[string]bool {
	names := map[string]bool{}
	addFields := func(fl *ast.FieldList) {
		if fl == nil {
			return
		}
		for _, f := range fl.List {
			for _, n := range f.Names {
				names[n.Name] = true
			}
		}
	}
	addFields(fn.Recv)
	addFields(fn.Type.Params)
	addFields(fn.Type.Results)
	ast.Inspect(fn.Body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.FuncLit:
			addFields(x.Type.Params)
			addFields(x.Type.Results)
		case *ast.AssignStmt:
			if x.Tok == token.DEFINE {
				for _, l := range x.Lhs {
					if id, ok := l.(*ast.Ident); ok {
						names[id.Name] = true
					}
				}
			}
		case *ast.RangeStmt:
			if x.Tok == token.DEFINE {
				for _, l := range []ast.Expr{x.Key, x.Value} {
					if id, ok := l.(*ast.Ident); ok {
						names[id.Name] = true
					}
				}
			}
		case *ast.ValueSpec:
			for _, id := range x.Names {
				names[id.Name] = true
			}
		}
		return true
	})
	return names
}

// scanGlobals returns "pkg: name  # kinds" style entries for the whole module.
func scanGlobals(t *testing.T) map[string]string {
	t.Helper()
	res := map[string]string{}
	var files []fileRec
	cands := map[string]int{} // literal-initialised read-only-candidate map tables
	fset := token.NewFileSet()
	for _, p := range listPkgDirs(t) {
		pkg, ok := rel(p.ImportPath)
		if !ok {
			continue
		}
		if strings.HasPrefix(pkg, "orm/") && isTestSupport(pkg) {
			continue // orm test-support packages hold test fixtures, not runtime state
		}
		if pkg == "" {
			pkg = "."
		}
		declared := map[string]string{}       // name -> type kind
		onceVals := map[string]*ast.FuncLit{} // sync.OnceValue(s) memoised constants -> their builder
		mutated := map[string]bool{}
		var funcs []*ast.FuncDecl
		var pkgFiles []*ast.File
		for _, name := range p.GoFiles {
			f, err := parser.ParseFile(fset, filepath.Join(p.Dir, name), nil, parser.ParseComments|parser.SkipObjectResolution)
			if err != nil {
				t.Fatalf("parse %s: %v", name, err)
			}
			if !isGenerated(f) {
				pkgFiles = append(pkgFiles, f)
			}
		}
		named := flatNamedTypes(pkgFiles)
		for _, name := range p.GoFiles {
			f, err := parser.ParseFile(fset, filepath.Join(p.Dir, name), nil, parser.ParseComments|parser.SkipObjectResolution)
			if err != nil {
				t.Fatalf("parse %s: %v", name, err)
			}
			if isGenerated(f) {
				continue
			}
			files = append(files, fileRec{pkg: pkg, f: f})
			for _, d := range f.Decls {
				switch x := d.(type) {
				case *ast.GenDecl:
					if x.Tok != token.VAR {
						continue
					}
					for _, s := range x.Specs {
						vs := s.(*ast.ValueSpec)
						for i, id := range vs.Names {
							if id.Name == "_" || strings.HasPrefix(id.Name, "Err") || strings.HasPrefix(id.Name, "err") {
								continue
							}
							if i < len(vs.Values) && isRegistryNew(vs.Values[i]) {
								continue // internal/registry is the sanctioned extension-point state
							}
							kind := ""
							if vs.Type != nil {
								kind = typeKind(vs.Type)
							} else if i < len(vs.Values) {
								kind = typeKind(vs.Values[i])
							}
							declared[id.Name] = kind
							if i < len(vs.Values) {
								if fl := onceValueBuilder(vs.Values[i]); fl != nil {
									onceVals[id.Name] = fl
								}
							}
							if kind == "map" && i < len(vs.Values) {
								if vk := literalMapValueKind(vs.Type, vs.Values[i], named); vk != valNone {
									cands[pkg+": "+id.Name] = vk
								}
							}
						}
					}
				case *ast.FuncDecl:
					if x.Body != nil {
						funcs = append(funcs, x)
					}
				}
			}
		}
		for _, fn := range funcs {
			locals := localNames(fn)
			mark := func(e ast.Expr) {
				if id := rootIdent(e); id != "" && !locals[id] {
					if _, ok := declared[id]; ok {
						mutated[id] = true
					}
				}
			}
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.AssignStmt:
					if x.Tok != token.DEFINE {
						for _, l := range x.Lhs {
							mark(l)
						}
					}
				case *ast.IncDecStmt:
					mark(x.X)
				case *ast.UnaryExpr:
					if x.Op == token.AND {
						mark(x.X)
					}
				case *ast.CallExpr:
					switch fun := x.Fun.(type) {
					case *ast.SelectorExpr:
						if mutatingMethods[fun.Sel.Name] {
							mark(fun.X)
						}
					case *ast.Ident:
						if (fun.Name == "delete" || fun.Name == "clear") && len(x.Args) > 0 {
							mark(x.Args[0])
						}
					}
				}
				return true
			})
		}
		for name, fl := range onceVals {
			if !writesPackageVar(fl, declared) {
				delete(declared, name) // a pure lazily built constant, not process state
			}
		}
		for name, kind := range declared {
			var tags []string
			if kind != "" {
				tags = append(tags, kind)
			}
			if mutated[name] {
				tags = append(tags, "mutated")
			}
			if len(tags) > 0 {
				res[pkg+": "+name] = strings.Join(tags, ",")
			}
		}
	}
	// Drop provably read-only literal tables: they are constants, not state.
	for k := range immutableMaps(files, cands) {
		if res[k] == "map" {
			delete(res, k)
		}
	}
	return res
}

func readAllowlist(t *testing.T) map[string]bool {
	f, err := os.Open(allowlistFile)
	if err != nil {
		t.Fatalf("open %s: %v (generate with UPDATE_GLOBALS_ALLOWLIST=1)", allowlistFile, err)
	}
	defer f.Close()
	set := map[string]bool{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if i := strings.Index(line, "  #"); i >= 0 {
			line = strings.TrimSpace(line[:i])
		}
		set[line] = true
	}
	return set
}

func writeAllowlist(t *testing.T, cur map[string]string) {
	keys := make([]string, 0, len(cur))
	for k := range cur {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	var b strings.Builder
	b.WriteString("# Package-level mutable state allowlist (see globals_test.go).\n")
	b.WriteString("# Format: <package>: <var>  # kinds. New globals must not be added;\n")
	b.WriteString("# delete an entry when the state moves into an instance.\n")
	last := ""
	for _, k := range keys {
		pkg := k[:strings.Index(k, ": ")]
		if pkg != last {
			fmt.Fprintf(&b, "\n")
			last = pkg
		}
		fmt.Fprintf(&b, "%s  # %s\n", k, cur[k])
	}
	if err := os.WriteFile(allowlistFile, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}

func TestGlobals(t *testing.T) {
	cur := scanGlobals(t)
	if os.Getenv("UPDATE_GLOBALS_ALLOWLIST") != "" {
		writeAllowlist(t, cur)
		t.Logf("wrote %d entries to %s", len(cur), allowlistFile)
		return
	}
	allowed := readAllowlist(t)
	var added, stale []string
	for k, kind := range cur {
		if !allowed[k] {
			added = append(added, fmt.Sprintf("%s  # %s", k, kind))
		}
	}
	for k := range allowed {
		if _, ok := cur[k]; !ok {
			stale = append(stale, k)
		}
	}
	sort.Strings(added)
	sort.Strings(stale)
	for _, s := range added {
		t.Errorf("new package-level mutable state (move it into an instance, or allowlist it): %s", s)
	}
	for _, s := range stale {
		t.Errorf("allowlist entry no longer exists, delete it from %s: %s", allowlistFile, s)
	}
}

// TestScanGlobalsDetect pins the detector's behavior on a synthetic package.
func TestScanGlobalsDetect(t *testing.T) {
	src := `package x
import ("sync"; "sync/atomic")
var A = map[string]int{}
var B sync.Map
var C atomic.Pointer[int]
var D int
var E int
var F = 3
var ErrX = 1
func f() { D = 1; _ = E }
func g() { F := 2; F++ }
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, d := range f.Decls {
		if gd, ok := d.(*ast.GenDecl); ok && gd.Tok == token.VAR {
			for _, s := range gd.Specs {
				vs := s.(*ast.ValueSpec)
				var k string
				if vs.Type != nil {
					k = typeKind(vs.Type)
				} else if len(vs.Values) > 0 {
					k = typeKind(vs.Values[0])
				}
				got[vs.Names[0].Name] = k
			}
		}
	}
	for name, want := range map[string]string{"A": "map", "B": "sync.Map", "C": "atomic.Pointer", "D": ""} {
		if got[name] != want {
			t.Errorf("typeKind(%s)=%q want %q", name, got[name], want)
		}
	}
	for _, d := range f.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if ok && fn.Name.Name == "g" && !localNames(fn)["F"] {
			t.Error("shadowing local F not detected")
		}
	}
}

// isRegistryNew reports whether e is a call of registry.New[...](...).
func isRegistryNew(e ast.Expr) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	fun := call.Fun
	if idx, ok := fun.(*ast.IndexListExpr); ok {
		fun = idx.X
	} else if idx, ok := fun.(*ast.IndexExpr); ok {
		fun = idx.X
	}
	sel, ok := fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "New" {
		return false
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "registry"
}

// onceValueBuilder returns the builder literal of `sync.OnceValue(s)/OnceFunc(func() ...)`; a builder that is
// a named function (not a literal) is returned as an empty literal, nil for anything else.
func onceValueBuilder(e ast.Expr) *ast.FuncLit {
	call, ok := e.(*ast.CallExpr)
	if !ok || len(call.Args) != 1 {
		return nil
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || (sel.Sel.Name != "OnceValue" && sel.Sel.Name != "OnceValues" && sel.Sel.Name != "OnceFunc") {
		return nil
	}
	if pk, ok := sel.X.(*ast.Ident); !ok || pk.Name != "sync" {
		return nil
	}
	if fl, ok := call.Args[0].(*ast.FuncLit); ok {
		return fl
	}
	return &ast.FuncLit{Body: &ast.BlockStmt{}}
}

// writesPackageVar reports whether the closure assigns, increments, takes the address of or mutates a
// package-level variable (shadowing is ignored, which only makes the check stricter).
func writesPackageVar(fl *ast.FuncLit, declared map[string]string) bool {
	found := false
	hit := func(e ast.Expr) {
		if _, ok := declared[rootIdent(e)]; ok {
			found = true
		}
	}
	ast.Inspect(fl.Body, func(n ast.Node) bool {
		switch x := n.(type) {
		case *ast.AssignStmt:
			if x.Tok != token.DEFINE {
				for _, l := range x.Lhs {
					hit(l)
				}
			}
		case *ast.IncDecStmt:
			hit(x.X)
		case *ast.UnaryExpr:
			if x.Op == token.AND {
				hit(x.X)
			}
		case *ast.CallExpr:
			if sel, ok := x.Fun.(*ast.SelectorExpr); ok && mutatingMethods[sel.Sel.Name] {
				hit(sel.X)
			}
		}
		return true
	})
	return found
}
