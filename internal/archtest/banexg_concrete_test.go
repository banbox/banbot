package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// banbot consumes banexg through the Venue core interface and its capability interfaces only. A concrete
// exchange type is banexg's business (exchange-specific logic belongs there), so the guard rejects, in every file
// of the module (tests included):
//   - an import of a concrete exchange package (github.com/banbox/banexg/exchanges/...);
//   - a type assertion or type switch case to the base struct *banexg.Exchange, to a type of an exchange package,
//     or to an interface literal declaring GetExg (the removed back door to the base struct).
func TestBanexgConcreteTypesAreNeverAsserted(t *testing.T) {
	const banexgPath = "github.com/banbox/banexg"
	root := "../.."
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, path)
		if d.IsDir() {
			if path != root && (strings.HasPrefix(d.Name(), ".") || rel == "web/ui" || rel == "tmp") {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") {
			return nil
		}
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		exchangePkgs := map[string]bool{} // local names of imported exchange packages
		baseNames := map[string]bool{}    // local names of the banexg root package
		for _, imp := range file.Imports {
			ip, _ := strconv.Unquote(imp.Path.Value)
			name := filepath.Base(ip)
			if imp.Name != nil {
				name = imp.Name.Name
			}
			switch {
			case ip == banexgPath:
				baseNames[name] = true
			case strings.HasPrefix(ip, banexgPath+"/exchanges/"):
				exchangePkgs[name] = true
				t.Errorf("%s imports the concrete exchange package %s", rel, ip)
			}
		}
		concrete := func(typ ast.Expr) string {
			if star, ok := typ.(*ast.StarExpr); ok {
				typ = star.X
			}
			switch x := typ.(type) {
			case *ast.SelectorExpr:
				if id, ok := x.X.(*ast.Ident); ok {
					if baseNames[id.Name] && x.Sel.Name == "Exchange" || exchangePkgs[id.Name] {
						return id.Name + "." + x.Sel.Name
					}
				}
			case *ast.InterfaceType:
				for _, m := range x.Methods.List {
					for _, name := range m.Names {
						if name.Name == "GetExg" {
							return "interface{ GetExg }"
						}
					}
				}
			}
			return ""
		}
		ast.Inspect(file, func(n ast.Node) bool {
			var types []ast.Expr
			switch x := n.(type) {
			case *ast.TypeAssertExpr:
				if x.Type != nil {
					types = append(types, x.Type)
				}
			case *ast.CaseClause:
				types = append(types, x.List...)
			}
			for _, typ := range types {
				if name := concrete(typ); name != "" {
					t.Errorf("%s: %s asserts the concrete banexg type %s; use a capability interface", fset.Position(typ.Pos()), rel, name)
				}
			}
			return true
		})
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}
