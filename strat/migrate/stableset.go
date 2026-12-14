package migrate

import (
	"go/ast"
	"go/parser"
	"go/token"
	"path"
	"slices"
	"strings"

	"github.com/banbox/banbot/internal/sdkset"
)

// RuleOutsideSet reports a `pkg.Name` of the migrated file that is outside the stable import set of strategy
// authors (`banbot tool sdk-imports`): engine or host API, or a name that no longer exists in a narrowed package.
// The file may still compile; a host that limits strategy imports to the stable set rejects it.
const RuleOutsideSet = "outside-stable-set"

// outsideWhy are the hints of the symbols real strategies still name after migration, by package name and symbol.
var outsideWhy = map[string]string{
	"orders.ProcessJobOrders": "engine API: the stable set has no call that processes the requests queued in an auxiliary callback",
	"core.ApiClient":          "the caller record of the OnPostApi callback is not part of the stable set",
	"core.DefaultDateFmt":     "write the layout string itself (\"2006-01-02 15:04:05\")",
	"btime.UTCStamp":          "the engine clock is not part of the stable set: use the time of the current bar (s.Env.TimeStop)",
	"btime.ToDateStr":         "use time.UnixMilli(ms).UTC().Format(layout)",
	"colls.KeysOfMap":         "use slices.Collect(maps.Keys(m))",
	"colls.ValsOfMap":         "use slices.Collect(maps.Values(m))",
	"corr.CalcCorrMat":        "use gonum.org/v1/gonum/stat.CorrelationMatrix",
}

// StableName reports whether `pkgPath.name` is inside the stable import set (internal/sdkset): the standard library
// and packages of other authors are, a banbot, banexg or banta name only when the set lists it.
func StableName(pkgPath, name string) bool {
	if first, _, _ := strings.Cut(pkgPath, "/"); !strings.Contains(first, ".") {
		return true // standard library
	}
	if slices.Contains(sdkset.ExternalModules(), pkgPath) {
		return true
	}
	if names, ok := sdkset.ExternalSymbols()[pkgPath]; ok {
		return slices.Contains(names, name)
	}
	rel, ok := strings.CutPrefix(pkgPath, sdkset.Module+"/")
	if !ok {
		return sdkset.Allowed(pkgPath)
	}
	names, ok := sdkset.Packages()[rel]
	if !ok {
		return false
	}
	if names == nil {
		return slices.Contains(sdkset.SurfaceNames(rel), name)
	}
	return slices.Contains(names, name)
}

// OutsideRef is one reference of a source to a name outside the stable set.
type OutsideRef struct {
	Line   int
	Qual   string // the qualifier as written (the import name)
	Path   string // the import path
	Name   string
	Symbol string // Path + "." + Name
}

// OutsideStableSet lists the `pkg.Name` references of a Go source that are outside the stable set, in source order.
func OutsideStableSet(name string, src []byte) ([]OutsideRef, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	imps := map[string]string{}
	for _, spec := range file.Imports {
		if spec.Name == nil || (spec.Name.Name != "_" && spec.Name.Name != ".") {
			imps[importBase(spec)] = strings.Trim(spec.Path.Value, `"`)
		}
	}
	var out []OutsideRef
	ast.Inspect(file, func(n ast.Node) bool {
		sel, ok := n.(*ast.SelectorExpr)
		if !ok {
			return true
		}
		id, ok := sel.X.(*ast.Ident)
		if !ok {
			return true
		}
		if imp := imps[id.Name]; imp != "" && !StableName(imp, sel.Sel.Name) {
			out = append(out, OutsideRef{Line: fset.Position(sel.Pos()).Line, Qual: id.Name, Path: imp, Name: sel.Sel.Name,
				Symbol: imp + "." + sel.Sel.Name})
		}
		return true
	})
	return out, nil
}

// outsideItems are the report items of the references outside the stable set that no manual item of the same line
// already names (a removed API is reported once, by its manual row).
func outsideItems(name string, src []byte, skipped []Item) []Item {
	refs, err := OutsideStableSet(name, src)
	if err != nil {
		return nil
	}
	var items []Item
	for _, ref := range refs {
		if ref.Path == stratPath && !slices.Contains(sdkset.EngineOnly()["strat"], ref.Name) {
			continue // a name the strat package does not have: old API, the compiler and the other rules report it
		}
		short := ref.Qual + "." + ref.Name
		dup := false
		for _, it := range skipped {
			if it.Line == ref.Line && strings.Contains(it.Reason, "."+ref.Name) {
				dup = true
				break
			}
		}
		if dup {
			continue
		}
		reason := short + " (" + ref.Path + ") is outside the stable import set"
		if why := outsideWhy[path.Base(ref.Path)+"."+ref.Name]; why != "" {
			reason += ": " + why
		}
		items = append(items, Item{Rule: RuleOutsideSet, Line: ref.Line, Reason: reason})
	}
	return items
}

// withOutside appends the outside-set items of the final source (in source order) to the skipped list.
func withOutside(name string, src []byte, skipped []Item) []Item {
	return append(skipped, outsideItems(name, src, skipped)...)
}
