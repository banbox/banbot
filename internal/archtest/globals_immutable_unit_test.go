package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// TestImmutableMapsClassifier pins which uses keep a literal map table counted as state.
func TestImmutableMapsClassifier(t *testing.T) {
	src := `package x
import "maps"
type kind uint8
var ro = map[string]int{"a": 1}
var named = map[string]kind{"a": 1}
var viaKeys = map[string]string{"a": "b"}
var written = map[string]int{"a": 1}
var passed = map[string]int{"a": 1}
var deleted = map[string]int{"a": 1}
var sl = map[string][]string{"a": {"b"}}
var slRead = map[string][]string{"a": {"b"}}
var slSorted = map[string][]string{"a": {"b"}}
var slElem = map[string][]string{"a": {"b"}}
var slInc = map[string][]int{"a": {1}}
var slAddr = map[string][]int{"a": {1}}
var slRangeVal = map[string][]string{"a": {"b"}}
var slRangeRead = map[string][]string{"a": {"b"}}
var slValues = map[string][]string{"a": {"b"}}
func f() (int, kind, []string, []string) {
	n := ro["a"] + len(ro)
	for range ro {}
	for k := range maps.Keys(viaKeys) { _ = k }
	written["b"] = 2
	use(passed)
	delete(deleted, "a")
	slSorted["a"] = nil
	slElem["a"][0] = "x"
	slInc["a"][0]++
	_ = &slAddr["a"][0]
	for _, v := range slRangeVal { v[0] = "x" }
	for _, v := range slRangeRead { for range v {}; _ = len(v); _ = v[0] }
	for v := range maps.Values(slValues) { v[0] = "x" }
	for range slRead["a"] {}
	return n, named["a"], sl["a"], slSorted["a"]
}
func g() { var ro = map[string]int{}; ro["z"] = 1 }
func use(map[string]int) {}
`
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, "x.go", src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatal(err)
	}
	named := flatNamedTypes([]*ast.File{f})
	cands := map[string]int{}
	for _, d := range f.Decls {
		gd, ok := d.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			continue
		}
		for _, s := range gd.Specs {
			vs := s.(*ast.ValueSpec)
			if k := literalMapValueKind(vs.Type, vs.Values[0], named); k != valNone {
				cands[": "+vs.Names[0].Name] = k
			}
		}
	}
	got := immutableMaps([]fileRec{{pkg: "", f: f}}, cands)
	want := map[string]bool{": ro": true, ": named": true, ": viaKeys": true, ": slRead": true, ": slRangeRead": true}
	for k := range cands {
		if got[k] != want[k] {
			t.Errorf("immutable(%s)=%v want %v", k, got[k], want[k])
		}
	}
}
