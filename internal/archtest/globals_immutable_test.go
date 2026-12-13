package archtest

import (
	"go/ast"
	"go/token"
	"path"
	"strconv"
	"strings"
)

// Structural immutability. A package-level map declared with a composite
// literal is a read-only lookup table (equivalent to a constant) when, across
// every non-test file of the module, each use of it is a plain element read
// (`m[k]` used as a value), a `range m` or `len(m)`, and its element type
// cannot alias mutable storage (basic types and struct{} only). Such tables
// carry no process state, so the globals guard does not count them. Any other
// use (passing the map on, returning it, writing an element, delete/clear,
// taking an address) keeps the entry counted. _test.go files are not scanned.

type fileRec struct {
	pkg string // module-relative package path ("" for the root)
	f   *ast.File
}

var basicValueTypes = map[string]bool{
	"bool": true, "string": true, "int": true, "int8": true, "int16": true, "int32": true, "int64": true,
	"uint": true, "uint8": true, "uint16": true, "uint32": true, "uint64": true, "float32": true,
	"float64": true, "byte": true, "rune": true,
}

const (
	valNone  = iota // element may alias mutable storage; the table is never treated as immutable
	valPlain        // basic type, flat struct of basic fields, or func: reading an element copies a value
	valSlice        // []basic: an element may only be ranged, measured, indexed or cloned
)

// basicLike reports whether e is a basic type or a same-package named type recorded in named.
func basicLike(e ast.Expr, named map[string]bool) bool {
	switch v := e.(type) {
	case *ast.Ident:
		return basicValueTypes[v.Name] || named[v.Name]
	case *ast.StructType:
		if v.Fields == nil {
			return true
		}
		for _, f := range v.Fields.List {
			if !basicLike(f.Type, named) {
				return false
			}
		}
		return true
	case *ast.FuncType:
		return true
	}
	return false
}

// flatNamedTypes returns the package's named types whose underlying type is basic-like (iterated to a fixpoint).
func flatNamedTypes(files []*ast.File) map[string]bool {
	named := map[string]bool{}
	for changed := true; changed; {
		changed = false
		for _, f := range files {
			for _, d := range f.Decls {
				gd, ok := d.(*ast.GenDecl)
				if !ok || gd.Tok != token.TYPE {
					continue
				}
				for _, sp := range gd.Specs {
					ts := sp.(*ast.TypeSpec)
					if !named[ts.Name.Name] && ts.TypeParams == nil && basicLike(ts.Type, named) {
						named[ts.Name.Name] = true
						changed = true
					}
				}
			}
		}
	}
	return named
}

// literalMapValueKind classifies a map composite literal by what reading one element can alias.
func literalMapValueKind(typ ast.Expr, val ast.Expr, named map[string]bool) int {
	cl, ok := val.(*ast.CompositeLit)
	if !ok {
		return valNone
	}
	mt, _ := typ.(*ast.MapType)
	if mt == nil {
		mt, _ = cl.Type.(*ast.MapType)
	}
	if mt == nil {
		return valNone
	}
	if basicLike(mt.Value, named) {
		return valPlain
	}
	if at, ok := mt.Value.(*ast.ArrayType); ok && at.Len == nil && basicLike(at.Elt, named) {
		return valSlice
	}
	return valNone
}

// sliceElemReadOnly reports whether the map element expression e (a slice) is only read through its context.
func sliceElemReadOnly(e ast.Expr, ctx ast.Node) bool {
	switch c := ctx.(type) {
	case *ast.RangeStmt:
		return c.X == e
	case *ast.IndexExpr:
		return c.X == e
	case *ast.BinaryExpr:
		return c.Op == token.EQL || c.Op == token.NEQ
	case *ast.CallExpr:
		if id, ok := c.Fun.(*ast.Ident); ok {
			return (id.Name == "len" || id.Name == "cap") && len(c.Args) == 1
		}
		if sel, ok := c.Fun.(*ast.SelectorExpr); ok {
			if pk, ok := sel.X.(*ast.Ident); ok && pk.Name == "slices" {
				switch sel.Sel.Name {
				case "Clone", "Contains", "Index", "Equal", "Max", "Min", "Collect":
					return true
				}
			}
		}
	}
	return false
}

// sliceReadOnly reports whether the slice expression e, whose ancestors are anc (outermost first), is only read:
// ranged, measured, compared, cloned, or indexed without the element being written (m[k][i] = v, m[k][i]++,
// &m[k][i]).
func sliceReadOnly(e ast.Expr, anc []ast.Node) bool {
	if len(anc) == 0 || !sliceElemReadOnly(e, anc[len(anc)-1]) {
		return false
	}
	idx, ok := anc[len(anc)-1].(*ast.IndexExpr)
	if !ok || len(anc) < 2 {
		return true
	}
	switch g := anc[len(anc)-2].(type) {
	case *ast.AssignStmt:
		for _, l := range g.Lhs {
			if l == ast.Expr(idx) {
				return false
			}
		}
	case *ast.IncDecStmt:
		return g.X != ast.Expr(idx)
	case *ast.UnaryExpr:
		return g.Op != token.AND
	}
	return true
}

// rangeValueReadOnly reports whether the value variable of a range over a slice-valued table (an alias of the
// element) is only read in the loop body.
func rangeValueReadOnly(r *ast.RangeStmt) bool {
	if r.Value == nil {
		return true
	}
	id, ok := r.Value.(*ast.Ident)
	if !ok {
		return false
	}
	if id.Name == "_" {
		return true
	}
	ok = true
	var stack []ast.Node
	ast.Inspect(r.Body, func(n ast.Node) bool {
		if n == nil {
			stack = stack[:len(stack)-1]
			return true
		}
		if use, isIdent := n.(*ast.Ident); isIdent && use.Name == id.Name && !sliceReadOnly(use, stack) {
			ok = false
		}
		stack = append(stack, n)
		return ok
	})
	return ok
}

// useIsReadOnly classifies one use of a package-level map. stack holds the
// ancestors of node, outermost first (the direct parent is the last element).
func useIsReadOnly(node ast.Node, stack []ast.Node, kind int) bool {
	if len(stack) == 0 {
		return false
	}
	switch p := stack[len(stack)-1].(type) {
	case *ast.RangeStmt:
		// a slice element handed to the loop variable aliases the table's storage
		return p.X == node && (kind != valSlice || rangeValueReadOnly(p))
	case *ast.CallExpr:
		switch f := p.Fun.(type) {
		case *ast.Ident:
			return f.Name == "len" && len(p.Args) == 1 && p.Args[0] == node
		case *ast.SelectorExpr: // maps.Keys / maps.Values / maps.All only read the table
			if pk, ok := f.X.(*ast.Ident); ok && pk.Name == "maps" {
				switch f.Sel.Name {
				case "Keys", "Values", "All":
					return len(p.Args) == 1 && p.Args[0] == node && (kind != valSlice || f.Sel.Name == "Keys")
				}
			}
		}
	case *ast.IndexExpr:
		if p.X != node || len(stack) < 2 {
			return false
		}
		parent := stack[len(stack)-2]
		switch g := parent.(type) {
		case *ast.AssignStmt:
			for _, l := range g.Lhs {
				if l == ast.Expr(p) {
					return false
				}
			}
		case *ast.IncDecStmt:
			if g.X == ast.Expr(p) {
				return false
			}
		case *ast.UnaryExpr:
			if g.Op == token.AND {
				return false
			}
		}
		if kind == valSlice {
			return sliceReadOnly(p, stack[:len(stack)-1])
		}
		return true
	}
	return false
}

func fileImportName(f *ast.File, importPath string) string {
	for _, im := range f.Imports {
		p, err := strconv.Unquote(im.Path.Value)
		if err != nil || p != importPath {
			continue
		}
		if im.Name != nil {
			return im.Name.Name
		}
		return path.Base(p)
	}
	return ""
}

// immutableMaps returns the "pkg: name" keys of candidate map tables that are provably read-only.
func immutableMaps(files []fileRec, cands map[string]int) map[string]bool {
	bad := map[string]bool{}
	byPkg := map[string]map[string]int{}
	for k := range cands {
		i := strings.Index(k, ": ")
		if byPkg[k[:i]] == nil {
			byPkg[k[:i]] = map[string]int{}
		}
		byPkg[k[:i]][k[i+2:]] = cands[k]
	}
	locals := map[*ast.FuncDecl]map[string]bool{}
	for _, fr := range files {
		names := byPkg[fr.pkg]
		imp := map[string]string{} // import name in this file -> candidate package
		for pkg, ns := range byPkg {
			if pkg == fr.pkg {
				continue
			}
			for n := range ns {
				if ast.IsExported(n) {
					if in := fileImportName(fr.f, modPath+"/"+pkg); in != "" {
						imp[in] = pkg
					}
					break
				}
			}
		}
		var stack []ast.Node
		var fn *ast.FuncDecl
		ast.Inspect(fr.f, func(n ast.Node) bool {
			if n == nil {
				if len(stack) > 0 {
					if d, ok := stack[len(stack)-1].(*ast.FuncDecl); ok && d == fn {
						fn = nil
					}
					stack = stack[:len(stack)-1]
				}
				return true
			}
			if d, ok := n.(*ast.FuncDecl); ok && d.Body != nil {
				fn = d
			}
			switch x := n.(type) {
			case *ast.Ident:
				if _, isCand := names[x.Name]; isCand && len(stack) > 0 && !isDeclOrField(x, stack[len(stack)-1]) {
					shadowed := false
					if fn != nil {
						l, ok := locals[fn]
						if !ok {
							l = localNames(fn)
							locals[fn] = l
						}
						shadowed = l[x.Name]
					}
					if !shadowed && !useIsReadOnly(x, stack, names[x.Name]) {
						bad[fr.pkg+": "+x.Name] = true
					}
				}
			case *ast.SelectorExpr:
				if id, ok := x.X.(*ast.Ident); ok {
					if pkg, ok := imp[id.Name]; ok && cands[pkg+": "+x.Sel.Name] != 0 && !useIsReadOnly(x, stack, cands[pkg+": "+x.Sel.Name]) {
						bad[pkg+": "+x.Sel.Name] = true
					}
				}
			}
			stack = append(stack, n)
			return true
		})
	}
	res := map[string]bool{}
	for k := range cands {
		if !bad[k] {
			res[k] = true
		}
	}
	return res
}

// isDeclOrField reports whether id is a declaration name or a selector's field name, not a variable use.
func isDeclOrField(id *ast.Ident, parent ast.Node) bool {
	switch p := parent.(type) {
	case *ast.SelectorExpr:
		return p.Sel == id
	case *ast.ValueSpec:
		for _, n := range p.Names {
			if n == id {
				return true
			}
		}
	}
	return false
}
