package ui

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"regexp"
	"strings"
	"testing"
)

// The editor's `ta.` / `banta.` completions (taCompletions in src/lib/dev/ban_hints.ts) are a hand written table of
// banta indicators; each label must still be an exported function or type of the banta module the build uses.
func TestTaCompletionsNameBantaExports(t *testing.T) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{.Dir}}", "github.com/banbox/banta").Output()
	if err != nil {
		t.Skipf("banta module directory unavailable: %v", err)
	}
	pkgs, err := parser.ParseDir(token.NewFileSet(), strings.TrimSpace(string(out)), func(fi os.FileInfo) bool {
		return !strings.HasSuffix(fi.Name(), "_test.go")
	}, 0)
	if err != nil {
		t.Fatal(err)
	}
	exported := map[string]bool{}
	for _, pkg := range pkgs {
		for _, file := range pkg.Files {
			for _, decl := range file.Decls {
				switch d := decl.(type) {
				case *ast.FuncDecl:
					if d.Recv == nil {
						exported[d.Name.Name] = true
					}
				case *ast.GenDecl:
					for _, spec := range d.Specs {
						switch sp := spec.(type) {
						case *ast.TypeSpec:
							exported[sp.Name.Name] = true
						case *ast.ValueSpec:
							for _, name := range sp.Names {
								exported[name.Name] = true
							}
						}
					}
				}
			}
		}
	}
	raw, err := os.ReadFile("src/lib/dev/ban_hints.ts")
	if err != nil {
		t.Fatal(err)
	}
	text := string(raw)
	start := strings.Index(text, "const taCompletions")
	end := strings.Index(text, "const banCompletions")
	if start < 0 || end < start {
		t.Fatal("taCompletions table not found")
	}
	labels := regexp.MustCompile(`label: '(\w+)'`).FindAllStringSubmatch(text[start:end], -1)
	if len(labels) < 20 {
		t.Fatalf("only %d ta completions found", len(labels))
	}
	for _, m := range labels {
		if !exported[m[1]] {
			t.Errorf("ta.%s is not exported by banta", m[1])
		}
	}
}
