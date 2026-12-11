package orm

import "testing"

// The first sid cached for a (scope, symbol) owns the identity; a second physical row of the same identity stays
// reachable by sid only (the catalog no longer prefers a row by its ExgReal: the field is gone).
func TestCatalogFirstSIDKeepsIdentity(t *testing.T) {
	catalog := NewCatalog()
	first := &Instrument{ID: 2, Scope: "macro", Symbol: "CPI_US"}
	second := &Instrument{ID: 1, Scope: "macro", Symbol: "CPI_US"}

	if err := catalog.CacheChecked(first); err != nil {
		t.Fatal(err)
	}
	if err := catalog.CacheChecked(second); err != nil {
		t.Fatal(err)
	}
	if got := catalog.Get("macro", "CPI_US"); got == nil || got == first || got.ID != first.ID {
		t.Fatalf("expected the first cached sid to keep the identity, got %+v", got)
	}
	if got := catalog.BySID(1); got == nil || got.Symbol != "CPI_US" {
		t.Fatalf("second physical row must stay reachable by sid, got %+v", got)
	}
	if catalog.SymbolCount() != 1 {
		t.Fatalf("SymbolCount = %d, want one logical identity", catalog.SymbolCount())
	}
}

func TestExSymbolAggRules(t *testing.T) {
	exs := &Instrument{Scope: "binance", Kind: KindSpot, AggRules: `{"rate":"avg","high":"max","bad":"wat"}`}
	if got := exs.AggRule("rate"); got != "avg" {
		t.Fatalf("expected avg, got %q", got)
	}
	if got := exs.AggRule("missing"); got != "last" {
		t.Fatalf("expected missing rule to default last, got %q", got)
	}
	if got := exs.AggRule("bad"); got != "last" {
		t.Fatalf("expected invalid rule to default last, got %q", got)
	}
}

func TestExSymbolCustomAggRule(t *testing.T) {
	if !RegisterAggRule("weighted_avg", func(rows []*DataRecord, field SeriesField) (any, error) {
		return nil, nil
	}) {
		t.Fatal("expected custom agg rule registration to succeed")
	}
	exs := &Instrument{AggRules: `{"rate":"weighted_avg","bad":"missing_custom"}`}
	if got := exs.AggRule("rate"); got != "weighted_avg" {
		t.Fatalf("expected registered custom rule, got %q", got)
	}
	if got := exs.AggRule("bad"); got != "last" {
		t.Fatalf("expected unregistered rule to default last, got %q", got)
	}
	if _, ok := GetAggRuleFunc("weighted_avg"); !ok {
		t.Fatal("expected registered custom function to be available")
	}
}

func TestExSymbolSetAggRulesKeepsCustomName(t *testing.T) {
	exs := &Instrument{}
	if err := exs.SetAggRules(map[string]string{"rate": "future_custom"}); err != nil {
		t.Fatalf("SetAggRules returned error: %v", err)
	}
	if !RegisterAggRule("future_custom", func(rows []*DataRecord, field SeriesField) (any, error) {
		return nil, nil
	}) {
		t.Fatal("expected custom agg rule registration to succeed")
	}
	if got := exs.AggRule("rate"); got != "future_custom" {
		t.Fatalf("expected custom rule name to survive SetAggRules, got %q", got)
	}
}
