package migrate

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"testing"
)

const modulePath = "github.com/banbox/banbot"

// qualifierDirs maps the package qualifiers the migrator writes into emitted source to their directories.
var qualifierDirs = map[string]string{
	"strat": "strat", "kit": "strat/kit", "engine": "strat/engine", "calendar": "market/calendar",
	"orders": "biz/orders", "cli": "cli",
}

// inputOnlyPaths are import paths of the OLD API that the migrator reads but never emits (they may be gone).
var inputOnlyPaths = map[string]bool{utilsPath: true, exgPath: true, factorPath: true, statisticsPath: true}

type pkgInfo struct {
	name    string
	top     map[string]bool // exported top-level declarations
	methods map[string]bool // "Type.Method" of exported and unexported receivers
}

// loadPkg parses the non-test files of a module-relative directory.
func loadPkg(t *testing.T, dir string) *pkgInfo {
	t.Helper()
	files, _ := filepath.Glob(filepath.Join("..", "..", filepath.FromSlash(dir), "*.go"))
	info := &pkgInfo{top: map[string]bool{}, methods: map[string]bool{}}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		info.name = file.Name.Name
		for _, d := range file.Decls {
			switch x := d.(type) {
			case *ast.FuncDecl:
				if x.Recv == nil {
					info.top[x.Name.Name] = true
					continue
				}
				recv := x.Recv.List[0].Type
				if star, ok := recv.(*ast.StarExpr); ok {
					recv = star.X
				}
				if id, ok := recv.(*ast.Ident); ok {
					info.methods[id.Name+"."+x.Name.Name] = true
				}
			case *ast.GenDecl:
				for _, s := range x.Specs {
					switch sp := s.(type) {
					case *ast.TypeSpec:
						info.top[sp.Name.Name] = true
					case *ast.ValueSpec:
						for _, n := range sp.Names {
							info.top[n.Name] = true
						}
					}
				}
			}
		}
	}
	if info.name == "" {
		t.Fatalf("%s: no Go package in the tree", dir)
	}
	return info
}

// migratorLiterals returns every string literal of the migrator's own (non-test) source.
func migratorLiterals(t *testing.T) []string {
	t.Helper()
	files, _ := filepath.Glob("*.go")
	var out []string
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			if lit, ok := n.(*ast.BasicLit); ok && lit.Kind == token.STRING {
				if s, err := strconv.Unquote(lit.Value); err == nil {
					out = append(out, s)
				}
			}
			return true
		})
	}
	return out
}

// Every import path the migrator can emit is an existing package of the module whose package name is the
// qualifier the rewrite writes.
func TestEmittedImportPathsExist(t *testing.T) {
	paths := map[string]bool{}
	for _, s := range migratorLiterals(t) {
		if s == modulePath || strings.HasPrefix(s, modulePath+"/") {
			paths[s] = true
		}
	}
	for _, target := range utilsMoves() {
		paths[target] = true
	}
	for _, want := range []string{calendarPath, ordersPath, cliPath, kitPath, enginePath, stratPath} {
		if !paths[want] {
			t.Errorf("import path %s is no longer in the migrator: update this test", want)
		}
	}
	var sorted []string
	for p := range paths {
		if !inputOnlyPaths[p] {
			sorted = append(sorted, p)
		}
	}
	sort.Strings(sorted)
	aliased := map[string]bool{factorCorePath: true, statarbPath: true}
	for _, p := range sorted {
		dir := strings.TrimPrefix(p, modulePath+"/")
		info := loadPkg(t, dir)
		if aliased[p] {
			continue // imported under an alias (the package name differs from the directory)
		}
		if info.name != path.Base(p) {
			t.Errorf("%s: package is named %q, the rewrite qualifies it as %q", p, info.name, path.Base(p))
		}
	}
	for _, p := range []string{calendarPath, ordersPath, cliPath} {
		if loadPkg(t, strings.TrimPrefix(p, modulePath+"/")).name != path.Base(p) {
			t.Errorf("%s: package name differs from the qualifier the rewrite writes", p)
		}
	}
}

var qualified = regexp.MustCompile(`\b(strat|kit|engine|calendar|orders|cli)\.([A-Z]\w*)\(`)

// Every `pkg.Symbol` the migrator can emit exists: the utils moves, the btime moves, the kit and engine tables,
// the strat names behind p.sel and the option tables, the facet method targets, and qualified names inside
// emitted text (a qualified call such as "calendar.MinutesIntoSession(").
func TestEmittedSymbolsExist(t *testing.T) {
	pkgs := map[string]*pkgInfo{}
	get := func(q string) *pkgInfo {
		if pkgs[q] == nil {
			pkgs[q] = loadPkg(t, qualifierDirs[q])
		}
		return pkgs[q]
	}
	need := map[string]string{} // "q.Name" -> origin
	add := func(q, name, origin string) { need[q+"."+name] = origin }

	for name, target := range utilsMoves() {
		pkgs["utils:"+target] = loadPkg(t, strings.TrimPrefix(target, modulePath+"/"))
		if !pkgs["utils:"+target].top[name] {
			t.Errorf("utilsMoves: %s has no exported %s", target, name)
		}
	}
	for name := range btimeMoved {
		add("calendar", name, "btimeMoved")
	}
	for _, name := range []string{"MinutesIntoSession", "NamedSession"} {
		add("calendar", name, "emitted call / hint")
	}
	add("orders", "ProcessJobOrders", "package-moves")
	add("cli", "RunCmd", "package-moves")
	add("strat", "RegisterStrategy", "package-moves")
	for name := range kitFuncs {
		add("kit", name, "kitFuncs")
	}
	for name := range engineIdents {
		add("engine", name, "engineIdents")
	}
	add("engine", "Of", "engineMethods")
	for _, m := range []map[string]string{enterSimple, exitSimple, exitFlags, wsKinds} {
		for _, name := range m {
			add("strat", name, "option tables")
		}
	}
	// strat names written through p.sel("Name") and qualified names inside emitted text
	files, _ := filepath.Glob("*.go")
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") || f == "rows.go" { // rows.go describes the OLD API
			continue
		}
		file, err := parser.ParseFile(fset, f, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.CallExpr:
				if sel, ok := x.Fun.(*ast.SelectorExpr); ok && sel.Sel.Name == "sel" && len(x.Args) == 1 {
					if lit, ok := x.Args[0].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						s, _ := strconv.Unquote(lit.Value)
						add("strat", s, f+": p.sel")
					}
				}
			case *ast.BasicLit:
				if x.Kind == token.STRING {
					s, _ := strconv.Unquote(x.Value)
					for _, m := range qualified.FindAllStringSubmatch(s, -1) {
						add(m[1], m[2], f+": text")
					}
				}
			}
			return true
		})
	}
	var keys []string
	for k := range need {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	for _, k := range keys {
		q, name, _ := strings.Cut(k, ".")
		if !get(q).top[name] {
			t.Errorf("the migrator emits %s (%s) but %s has no exported %s", k, need[k], qualifierDirs[q], name)
		}
	}

	// facet targets ("Orders().List" -> method List of JobOrders). Orders().Open/Close are deleted by design: they
	// are written only when the Enter/Exit rewrite cannot run, and the guide lists that as a manual row.
	facetTypes := map[string]string{"Orders": "JobOrders", "Feeds": "JobFeeds", "Facts": "JobFacts", "Wallet": "JobWallet"}
	removedFacets := map[string]bool{"Orders().Open": true, "Orders().Close": true}
	st := get("strat")
	for old, target := range facetMethods {
		if removedFacets[target] {
			continue
		}
		facet, method, ok := strings.Cut(target, "().")
		if !ok { // a method of the job itself
			if !st.methods["StratJob."+target] {
				t.Errorf("facetMethods[%s] -> StratJob.%s does not exist", old, target)
			}
			continue
		}
		if !st.methods[facetTypes[facet]+"."+method] {
			t.Errorf("facetMethods[%s] -> %s().%s does not exist (%s.%s)", old, facet, method, facetTypes[facet], method)
		}
	}
	eng := get("engine")
	for name := range engineMethods {
		if !eng.methods["Job."+name] {
			t.Errorf("engineMethods: engine.Job has no method %s", name)
		}
	}
	if !eng.methods["Job.Eng"] {
		t.Error("engine.Job.Eng is gone: engineKernelMethods are reached through it")
	}
	for name := range engineKernelMethods {
		if !st.methods["JobEngine."+name] {
			t.Errorf("engineKernelMethods: strat.JobEngine has no method %s", name)
		}
	}
}

// A main.go imports the process entry but no strat: entry.RunCmd became cli.RunCmd.
func TestMainEntryMigrates(t *testing.T) {
	src := "package main\n\nimport (\n\t_ \"example.com/proj/strats\"\n\t\"github.com/banbox/banbot/entry\"\n)\n\nfunc main() {\n\tentry.RunCmd()\n}\n"
	out, res, err := MigrateSource("main.go", []byte(src))
	if err != nil {
		t.Fatal(err)
	}
	want := "package main\n\nimport (\n\t_ \"example.com/proj/strats\"\n\t\"github.com/banbox/banbot/cli\"\n)\n\nfunc main() {\n\tcli.RunCmd()\n}\n"
	if string(out) != want || !res.Changed {
		t.Fatalf("migrated main.go:\n%s\nwant:\n%s", out, want)
	}
	again, res2, err := MigrateSource("main.go", out)
	if err != nil || res2.Changed || string(again) != want {
		t.Fatalf("second run changed the file: %v\n%s", err, again)
	}
}
