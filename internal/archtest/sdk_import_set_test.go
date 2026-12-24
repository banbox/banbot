package archtest

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/sdkset"
)

// The stable import set is defined once, in internal/sdkset (shared with `banbot tool sdk-imports`); these are the
// guard's views of it. The surface is snapshotted in internal/sdkset/sdk_import_set.txt and a diff fails the test
// until the snapshot is regenerated on purpose:
//
//	UPDATE_SDK_SURFACE=1 go test ./internal/archtest/ -run TestSDKImportSetSurface
//
// Commit the regenerated file together with the migration note (bandoc strat_api_migration) of the change.
var (
	sdkPackages          = sdkset.Packages()
	sdkExternalModules   = sdkset.ExternalModules()
	sdkExternalSymbols   = sdkset.ExternalSymbols()
	sdkSnapshotPath      = filepath.Join("..", "sdkset", sdkset.SnapshotFile)
	modulePrefix         = sdkset.Module + "/"
	sdkImportAllowedFunc = sdkset.Allowed
)

// sdkSurfaceDir is the source directory of a snapshot key: a banbot package below the module, or the full import
// path of a narrowed package of another module (resolved by the go tool, so the module cache or a replace works).
func sdkSurfaceDir(t *testing.T, key string) string {
	t.Helper()
	if _, ok := sdkExternalSymbols[key]; !ok {
		return filepath.Join("..", "..", filepath.FromSlash(key))
	}
	out, err := exec.Command("go", "list", "-f", "{{.Dir}}", key).Output()
	if err != nil || strings.TrimSpace(string(out)) == "" {
		t.Fatalf("go list %s: %v", key, err)
	}
	return strings.TrimSpace(string(out))
}

func TestSDKImportSetSurface(t *testing.T) {
	var lines []string
	names := map[string][]string{}
	for pkg, n := range sdkPackages {
		names[pkg] = n
	}
	for pkg, n := range sdkExternalSymbols {
		names[pkg] = n
	}
	pkgs := make([]string, 0, len(names))
	for pkg := range names {
		pkgs = append(pkgs, pkg)
	}
	sort.Strings(pkgs)
	for _, pkg := range pkgs {
		names, err := exportedSurface(sdkSurfaceDir(t, pkg), names[pkg], sdkset.EngineOnly()[pkg]...)
		if err != nil {
			t.Fatalf("%s: %v", pkg, err)
		}
		if len(names) == 0 {
			t.Fatalf("%s: SDK package exports nothing", pkg)
		}
		for _, n := range names {
			lines = append(lines, pkg+" "+n)
		}
	}
	lines = slices.DeleteFunc(lines, isPendingSDKName)
	got := strings.Join(lines, "\n") + "\n"
	path := sdkSnapshotPath
	if os.Getenv("UPDATE_SDK_SURFACE") != "" {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (generate with UPDATE_SDK_SURFACE=1)", err)
	}
	if string(want) != got {
		wantSet, gotSet := toSet(string(want)), toSet(got)
		var added, removed []string
		for l := range gotSet {
			if !wantSet[l] {
				added = append(added, l)
			}
		}
		for l := range wantSet {
			if !gotSet[l] {
				removed = append(removed, l)
			}
		}
		sort.Strings(added)
		sort.Strings(removed)
		t.Fatalf("the strategy SDK surface changed deliberately or not: added %v, removed %v\n"+
			"if intended, regenerate with UPDATE_SDK_SURFACE=1 and update bandoc strat_api_migration", added, removed)
	}
}

func toSet(s string) map[string]bool {
	m := map[string]bool{}
	for _, l := range strings.Split(strings.TrimSpace(s), "\n") {
		m[l] = true
	}
	return m
}

// exportedSurface lists the exported top-level declarations of a package directory (tests excluded): funcs,
// methods of exported types as "Type.Method", types, consts and vars. only narrows to the named top-level names
// (and their methods).
func exportedSurface(dir string, only []string, except ...string) ([]string, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.go"))
	if err != nil {
		return nil, err
	}
	keep := func(name string) bool {
		if slices.Contains(except, name) {
			return false
		}
		if len(only) == 0 {
			return true
		}
		for _, o := range only {
			if o == name {
				return true
			}
		}
		return false
	}
	set := map[string]bool{}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, parser.SkipObjectResolution)
		if err != nil {
			return nil, err
		}
		for _, decl := range file.Decls {
			switch d := decl.(type) {
			case *ast.FuncDecl:
				if !d.Name.IsExported() {
					continue
				}
				if d.Recv == nil {
					if keep(d.Name.Name) {
						set["func "+d.Name.Name] = true
					}
					continue
				}
				if recv := recvName(d.Recv.List[0].Type); ast.IsExported(recv) && keep(recv) {
					set["method "+recv+"."+d.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, spec := range d.Specs {
					switch s := spec.(type) {
					case *ast.TypeSpec:
						if s.Name.IsExported() && keep(s.Name.Name) {
							set["type "+s.Name.Name] = true
						}
					case *ast.ValueSpec:
						for _, n := range s.Names {
							if n.IsExported() && keep(n.Name) {
								set[strings.ToLower(d.Tok.String())+" "+n.Name] = true
							}
						}
					}
				}
			}
		}
	}
	out := make([]string, 0, len(set))
	for k := range set {
		out = append(out, k)
	}
	sort.Strings(out)
	if len(only) > 0 {
		for _, o := range only {
			found := false
			for _, k := range out {
				if strings.HasSuffix(k, " "+o) {
					found = true
				}
			}
			if !found {
				return nil, fmt.Errorf("listed SDK symbol %s does not exist", o)
			}
		}
	}
	return out, nil
}

func recvName(expr ast.Expr) string {
	switch e := expr.(type) {
	case *ast.StarExpr:
		return recvName(e.X)
	case *ast.IndexExpr:
		return recvName(e.X)
	case *ast.IndexListExpr:
		return recvName(e.X)
	case *ast.Ident:
		return e.Name
	}
	return ""
}

// Every engine-only name exists in its package (a rename cannot silently put the symbol back into the set) and
// the excluded names are not part of the snapshot.
func TestEngineOnlyNamesExistAndStayOutOfTheSnapshot(t *testing.T) {
	snap := sdkset.ParseSnapshot(sdkset.Snapshot())
	for rel, names := range sdkset.EngineOnly() {
		live, err := exportedSurface(sdkSurfaceDir(t, rel), nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, n := range names {
			found := false
			for _, l := range live {
				if strings.HasSuffix(l, " "+n) {
					found = true
				}
			}
			if !found {
				t.Errorf("%s: engine-only name %s does not exist", rel, n)
			}
			for _, sym := range snap[rel] {
				if top, _, _ := strings.Cut(sym.Name, "."); top == n {
					t.Errorf("%s: engine-only name %s is in the stable snapshot", rel, n)
				}
			}
		}
	}
}

// pendingBanexgNames are exported by banexg after the release go.mod requires. banbot is built against that release
// and against the banexg head (the site's replace), so the surface comparisons ignore them. When go.mod requires a
// release that has them, fold them into the snapshot (UPDATE_SDK_SURFACE=1) and empty this list.
var pendingBanexgNames = map[string]bool{"method OrderBook.Trim": true}

// isPendingSDKName accepts "kind name" (the export) and "package kind name" (the snapshot).
func isPendingSDKName(line string) bool {
	name := strings.TrimPrefix(line, "github.com/banbox/banexg ")
	return pendingBanexgNames[name]
}
