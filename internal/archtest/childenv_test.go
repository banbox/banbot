package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strings"
	"testing"
)

// childenvExempt lists the process launches that need not use pkg/childenv, by "file:function", each with its reason.
var childenvExempt = map[string]string{
	"config/common.go:macSystemProxy":                                "scutil reads the system proxy",
	"orm/storage/legacy_ops.go:BackupDatabase":                       "the operator's database tools, which need PG* from the environment",
	"orm/storage/questdb.go:startAndWait":                            "the operator's QuestDB server",
	"orm/storage/questdb.go:sysTotalMemMB":                           "reads the installed memory",
	"orm/storage/questdb_install.go:installQdbBrew":                  "the operator's explicit install command (brew)",
	"pkg/cliui/term.go:OpenBrowser":                                  "opens a URL in the user's browser",
	"pkg/sysx/sys.go:appleLanguage":                                  "reads the macOS UI language",
	"pkg/sysx/sys.go:detectLangCode":                                 "reads the system language",
	"script/sandbox/mem_other.go:residentBytes":                      "ps of a process id",
	"web/workspace/task/sched/process_other.go:ConfigureProcessTree": "taskkill of a process id",
}

// TestProcessLaunchesUseChildenv fails when a function starts a process without pkg/childenv and is not exempt: a new
// launch of a strategy binary or of the go command must not inherit this process's environment.
func TestProcessLaunchesUseChildenv(t *testing.T) {
	launchers := map[string]bool{"exec.Command": true, "exec.CommandContext": true, "os.StartProcess": true,
		"syscall.Exec": true, "syscall.ForkExec": true}
	skip := map[string]bool{"testdata": true, "testutil": true, "testenv": true, "testguard": true, "scripts": true, "node_modules": true, "vendor": true}
	found := map[string]bool{}
	root := "../.."
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && (skip[d.Name()] || strings.HasPrefix(d.Name(), ".")) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			return err
		}
		rel := strings.TrimPrefix(filepath.ToSlash(path), root+"/")
		for _, decl := range file.Decls {
			launches, helper, name := false, false, ""
			if fn, ok := decl.(*ast.FuncDecl); ok {
				name = fn.Name.Name
			}
			ast.Inspect(decl, func(n ast.Node) bool {
				sel, ok := n.(*ast.SelectorExpr)
				if !ok {
					return true
				}
				if id, ok := sel.X.(*ast.Ident); ok {
					// a reference counts too: a launcher kept in a variable starts processes as well
					launches = launches || launchers[id.Name+"."+sel.Sel.Name]
					helper = helper || id.Name == "childenv"
				}
				return true
			})
			if !launches || rel == "pkg/childenv/gotool.go" {
				continue
			}
			key := rel + ":" + name
			found[key] = true
			if !helper && childenvExempt[key] == "" {
				t.Errorf("%s starts a process without pkg/childenv: build its environment there (or add it to childenvExempt with the reason it runs no user code)", key)
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	for key := range childenvExempt {
		if !found[key] {
			t.Errorf("childenvExempt entry %s matches no launch; remove it", key)
		}
	}
}
