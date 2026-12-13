package archtest

import (
	"go/ast"
	"go/parser"
	"go/token"
	"sort"
	"testing"
)

// The strategy SDK gives one way to do each thing. This guard reads the declarations of package strat and fails
// when a removed duplicate comes back: job state exported as a mutable field, a second subscription or lifecycle
// hook, or a boolean that repeats the presence of a callback.
func TestStrategySDKHasOneWayPerThing(t *testing.T) {
	fset := token.NewFileSet()
	structs := map[string]map[string]bool{}
	for _, name := range []string{"types.go", "spec.go"} {
		file, err := parser.ParseFile(fset, "../../strat/"+name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, decl := range file.Decls {
			gen, ok := decl.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, spec := range gen.Specs {
				ts, ok := spec.(*ast.TypeSpec)
				if !ok {
					continue
				}
				st, ok := ts.Type.(*ast.StructType)
				if !ok {
					continue
				}
				fields := map[string]bool{}
				for _, f := range st.Fields.List {
					for _, n := range f.Names {
						if n.IsExported() {
							fields[n.Name] = true
						}
					}
				}
				structs[ts.Name.Name] = fields
			}
		}
	}

	// StratJob: identity, the data hub handle and the strategy's own state; all else is a method.
	allowed := map[string]bool{"Strat": true, "Env": true, "DataHub": true, "Ins": true, "TimeFrame": true, "Account": true, "More": true}
	var extra []string
	for name := range structs["StratJob"] {
		if !allowed[name] {
			extra = append(extra, name)
		}
	}
	sort.Strings(extra)
	if len(extra) > 0 {
		t.Errorf("strat.StratJob exports mutable state %v: keep it private and add a method if authors need it", extra)
	}

	removed := map[string][]string{
		"Handlers": {"OnPairInfos", "OnStratExit"},
		"Spec":     {"WsSubs", "BatchInOut", "BatchInfo"},
	}
	for typ, names := range removed {
		for _, name := range names {
			if structs[typ][name] {
				t.Errorf("strat.%s.%s is back: it duplicates another mechanism (OnDataSubs, OnShutDown, or the presence of OnBatchJobs/OnBatchInfos)", typ, name)
			}
		}
	}
}
