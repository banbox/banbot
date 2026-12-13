package orm

import "testing"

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
