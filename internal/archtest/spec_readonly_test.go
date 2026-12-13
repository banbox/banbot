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

// A *config.Spec is immutable: View() hands out the shared configuration and production code must never write
// through it (derive a new Spec with Derive/WithDirs instead). The guard flags, outside the config package and
// tests, an assignment or increment whose target is reached through a `.View()` call, directly
// (`spec.View().X = v`) or through a local that was assigned from `.View()` (`cfg := spec.View(); cfg.X = v`).
// Copies (`.View().Clone()`, `CloneForRun`) are fresh values and may be changed freely.
func TestSpecViewIsReadOnly(t *testing.T) {
	root := "../.."
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		if d.IsDir() {
			if path != root && (strings.HasPrefix(d.Name(), ".") || rel == "web/ui" || rel == "tmp" || rel == "config") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		for _, decl := range file.Decls {
			fn, ok := decl.(*ast.FuncDecl)
			if !ok || fn.Body == nil {
				continue
			}
			views := map[string]bool{} // locals holding a shared view
			ast.Inspect(fn.Body, func(n ast.Node) bool {
				switch x := n.(type) {
				case *ast.AssignStmt:
					for i, lhs := range x.Lhs {
						if i < len(x.Rhs) && x.Tok == token.DEFINE || x.Tok == token.ASSIGN {
							if id, ok := lhs.(*ast.Ident); ok && i < len(x.Rhs) {
								views[id.Name] = isViewCall(x.Rhs[i])
								continue
							}
						}
						if viaView(lhs, views) {
							t.Errorf("%s: write through a shared Spec view (derive a new Spec instead)", fset.Position(lhs.Pos()))
						}
					}
				case *ast.IncDecStmt:
					if viaView(x.X, views) {
						t.Errorf("%s: write through a shared Spec view (derive a new Spec instead)", fset.Position(x.Pos()))
					}
				}
				return true
			})
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// isViewCall reports whether e is `<expr>.View()`.
func isViewCall(e ast.Expr) bool {
	call, ok := e.(*ast.CallExpr)
	if !ok {
		return false
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	return ok && sel.Sel.Name == "View" && len(call.Args) == 0
}

// viaView reports whether the assignment target is a field/element path rooted at a View() call or a view local.
func viaView(e ast.Expr, views map[string]bool) bool {
	steps := 0
	for {
		switch x := e.(type) {
		case *ast.SelectorExpr:
			e = x.X
			steps++
		case *ast.IndexExpr:
			e = x.X
			steps++
		case *ast.StarExpr:
			e = x.X
			steps++
		case *ast.ParenExpr:
			e = x.X
		case *ast.CallExpr:
			return steps > 0 && isViewCall(x)
		case *ast.Ident:
			return steps > 0 && views[x.Name]
		default:
			return false
		}
	}
}
