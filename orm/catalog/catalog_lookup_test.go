package catalog

import (
	"context"
	"slices"
	"strings"
	"testing"

	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/orm/ormtest"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
)

// twoMarketCatalog binds two markets of different venues that both list the symbol AAA (two sids) and one that
// only market "a" lists (BBB).
func twoMarketCatalog(t *testing.T) (*Catalog, *exgmarket.MarketCtx, *exgmarket.MarketCtx) {
	t.Helper()
	venueA := ormtest.NewMarketVenue("brokera", "", ormtest.ListedStockMarket("AAA", "", 0.01), ormtest.ListedStockMarket("BBB", "", 0.01))
	venueB := ormtest.NewMarketVenue("brokerb", "", ormtest.ListedStockMarket("AAA", "", 0.01))
	markets := &exgmarket.Markets{}
	a := markets.AddMarket(&exgmarket.MarketCtx{Label: "a"}, venueA, venueA)
	b := markets.AddMarket(&exgmarket.MarketCtx{Label: "b"}, venueB, venueB)
	c := NewCatalogWithAllocator(nil)
	c.BindMarkets(markets)
	if _, err := c.SyncMarkets(context.Background(), markets, MarketSyncOptions{}); err != nil {
		t.Fatal(err)
	}
	return c, a, b
}

func TestCatalogLookupSameSymbolInTwoMarkets(t *testing.T) {
	c, _, _ := twoMarketCatalog(t)

	_, err := c.Lookup("AAA")
	if err == nil || err.Code != core.ErrInvalidSymbol ||
		!strings.Contains(err.Short(), "symbol AAA is ambiguous: markets a, b; pass the market label") {
		t.Fatalf("Lookup of a symbol two markets list = %v", err)
	}
	insA, err := c.Lookup("AAA", "a")
	if err != nil || insA == nil {
		t.Fatalf("Lookup(AAA, a) = %v, %v", insA, err)
	}
	insB, err := c.Lookup("AAA", "b")
	if err != nil || insB == nil {
		t.Fatalf("Lookup(AAA, b) = %v, %v", insB, err)
	}
	if insA.ID == insB.ID || insA.Scope == insB.Scope {
		t.Fatalf("the same symbol in two markets must be two instruments: %+v %+v", insA, insB)
	}
	// both labels asked: still ambiguous; a symbol only one market lists needs no label
	if _, err = c.Lookup("AAA", "a", "b"); err == nil || !strings.Contains(err.Short(), "is ambiguous") {
		t.Fatalf("Lookup over both labels = %v", err)
	}
	// an unlabelled pair name split by SplitPairName passes an empty label
	label, plain := c.SplitPairName("BBB")
	if ins, err := c.Lookup(plain, label); err != nil || ins == nil || ins.Scope != insA.Scope {
		t.Fatalf("Lookup(BBB, \"\") = %v, %v", ins, err)
	}
	if ins, err := c.Lookup("BBB"); err != nil || ins == nil || ins.Scope != insA.Scope {
		t.Fatalf("Lookup(BBB) = %v, %v", ins, err)
	}
	// `label@symbol` is the same as passing the label
	if ins, err := c.Lookup("b@AAA"); err != nil || ins == nil || ins.ID != insB.ID {
		t.Fatalf("Lookup(b@AAA) = %v, %v", ins, err)
	}
	if _, err = c.Lookup("BBB", "b"); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("Lookup of a symbol outside the market = %v", err)
	}
	if _, err = c.Lookup("AAA", "nope"); err == nil || !strings.Contains(err.Short(), `unknown market "nope"`) {
		t.Fatalf("Lookup in an unknown market = %v", err)
	}
	if _, err = c.Lookup("ZZZ"); err == nil || err.Code != core.ErrInvalidSymbol {
		t.Fatalf("Lookup of an unknown symbol = %v", err)
	}
}

func TestCatalogSplitAndJoinPairName(t *testing.T) {
	c, _, _ := twoMarketCatalog(t)
	cases := []struct{ in, label, symbol string }{
		{"a@AAA", "a", "AAA"},
		{"b@AAA", "b", "AAA"},
		{"AAA", "", "AAA"},
		{"nope@AAA", "", "nope@AAA"}, // the prefix is not a bound market: a plain symbol
		{"a@", "", "a@"},
		{"@AAA", "", "@AAA"},
	}
	for _, tc := range cases {
		if label, symbol := c.SplitPairName(tc.in); label != tc.label || symbol != tc.symbol {
			t.Errorf("SplitPairName(%q) = %q, %q; want %q, %q", tc.in, label, symbol, tc.label, tc.symbol)
		}
	}
	if JoinPairName("a", "AAA") != "a@AAA" || JoinPairName("", "AAA") != "AAA" {
		t.Fatal("JoinPairName")
	}
}

func TestCatalogResolveNamesAndConfigSymbolsSameSymbol(t *testing.T) {
	c, _, _ := twoMarketCatalog(t)
	insA, _ := c.Lookup("AAA", "a")
	insB, _ := c.Lookup("AAA", "b")

	// a bare name is read in every market: two instruments in market order
	got, err := c.ResolveNames([]string{"AAA", "BBB"}, nil)
	if err != nil || len(got) != 3 || got[0].ID != insA.ID || got[1].ID != insB.ID || got[2].Symbol != "BBB" {
		t.Fatalf("ResolveNames(AAA, BBB) = %v, %v", got, err)
	}
	// `label@symbol` picks one market; duplicate sids are dropped
	got, err = c.ResolveNames([]string{"b@AAA", "AAA"}, nil)
	if err != nil || len(got) != 2 || got[0].ID != insB.ID || got[1].ID != insA.ID {
		t.Fatalf("ResolveNames(b@AAA, AAA) = %v, %v", got, err)
	}
	// a label outside the asked markets is an error
	if _, err = c.ResolveNames([]string{"b@AAA"}, []string{"a"}); err == nil {
		t.Fatal("a label outside the policy's markets must fail")
	}
	// names after resolution: the plain symbol when unique, `label@symbol` when two markets list it
	if c.PairName(insA) != "a@AAA" || c.PairName(insB) != "b@AAA" {
		t.Fatalf("PairName = %q, %q", c.PairName(insA), c.PairName(insB))
	}
	bbb, _ := c.Lookup("BBB")
	if c.PairName(bbb) != "BBB" {
		t.Fatalf("PairName(BBB) = %q", c.PairName(bbb))
	}

	cfg := &config.Config{
		Markets: map[string]*config.MarketConfig{"a": {Venue: "brokera"}, "b": {Venue: "brokerb"}},
		Pairs:   []string{"b@AAA", "BBB", "AAA"},
		Policies: []*config.RunPolicyConfig{
			{Name: "only_b", Markets: []string{"b"}, Pairs: []string{"AAA"}, PairParams: map[string]map[string]float64{"AAA": {"len": 5}}},
		},
	}
	if err := c.ResolveConfigSymbols(cfg); err != nil {
		t.Fatal(err)
	}
	if want := []string{"b@AAA", "BBB", "a@AAA"}; !slices.Equal(cfg.Pairs, want) {
		t.Fatalf("pairs = %v, want %v", cfg.Pairs, want)
	}
	policy := cfg.Policies[0]
	if want := []string{"b@AAA"}; !slices.Equal(policy.Pairs, want) {
		t.Fatalf("policy pairs = %v, want %v", policy.Pairs, want)
	}
	if params := policy.PairParams["b@AAA"]; params["len"] != 5 || len(policy.PairParams) != 1 {
		t.Fatalf("policy pair_params = %v", policy.PairParams)
	}
	// resolved names resolve back to the same instruments
	back, err := c.ResolveNames(cfg.Pairs, nil)
	if err != nil || len(back) != 3 || back[0].ID != insB.ID || back[1].Symbol != "BBB" || back[2].ID != insA.ID {
		t.Fatalf("round trip = %v, %v", back, err)
	}
	if again := slices.Clone(cfg.Pairs); c.ResolveConfigSymbols(cfg) != nil || !slices.Equal(cfg.Pairs, again) {
		t.Fatalf("second resolve changed pairs: %v", cfg.Pairs)
	}
}
