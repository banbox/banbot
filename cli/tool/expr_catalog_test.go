package tool

import (
	"encoding/json"
	"github.com/banbox/banbot/cli/cmdkit"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/fin"
)

func TestExprCatalogPayload(t *testing.T) {
	got := BuildExprCatalog()
	byName := map[string]ExprFunction{}
	for _, fn := range got.Functions {
		if fn.Signature == "" || fn.Returns != "series" || fn.Aliases == nil {
			t.Errorf("function %+v", fn)
		}
		byName[fn.Name] = fn
	}
	if ema := byName["ts.ema"]; ema.Inputs == nil || *ema.Inputs != 1 || len(ema.Params) != 1 || ema.Params[0].Kind != "period" {
		t.Fatalf("ts.ema = %+v", ema)
	}
	if m := byName["member"]; m.Inputs != nil || m.Params != nil {
		t.Fatalf("member is a front-end form without a structured shape: %+v", m)
	}
	if len(got.BarFamilies) == 0 || len(got.Fundamentals) == 0 {
		t.Fatalf("empty field catalogs: %d families, %d fundamentals", len(got.BarFamilies), len(got.Fundamentals))
	}
	for _, family := range got.BarFamilies {
		if len(family.Fields) < 5 || family.Fields[0].Name != "open" || family.Fields[0].Type != "float" || family.Fields[0].Aggregation != "first" {
			t.Errorf("family %+v", family)
		}
	}
	// the documented fundamentals fields are exactly the stored standard fields
	want := 0
	for _, s := range fin.FinStatements() {
		want += len(fin.FinStdFields(s))
	}
	if len(got.Fundamentals) != want {
		t.Fatalf("%d fundamentals entries for %d standard fields", len(got.Fundamentals), want)
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(got), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	path := filepath.Join("testdata", "expr_catalog.golden.json")
	if *updateGolden {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	golden, err := os.ReadFile(path)
	if err != nil || string(golden) != string(raw) {
		t.Fatalf("the expr-catalog payload changed (err=%v); review and run go test ./cli/tool -run TestExprCatalogPayload -update", err)
	}
}

// TestExprCatalogDocumentsEveryFundamentalsField: the bandoc factor guide (both languages) names every standard
// fundamentals field the catalog lists, so the docs and the command cannot drift.
func TestExprCatalogDocumentsEveryFundamentalsField(t *testing.T) {
	for _, lang := range []string{"zh-CN", "en-US"} {
		raw, err := os.ReadFile(filepath.Join("..", "..", "bandoc", lang, "guide", "factor.md"))
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range fin.FinFieldCatalog() {
			if !strings.Contains(string(raw), "`"+m.Name+"`") {
				t.Errorf("%s factor.md does not mention fundamentals field %s.%s", lang, m.Statement, m.Name)
			}
		}
	}
}
