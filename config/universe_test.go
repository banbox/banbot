package config

import (
	"reflect"
	"strings"
	"testing"
)

const universeMarkets = `
markets:
  crypto: {venue: binance, type: linear}
  us_stock: {data: eodhd, broker: longbridge}
base_currency: USD
`

func TestUniverseYAMLLoadsEveryForm(t *testing.T) {
	snapshot, err := loadMarketsYAML(t, universeMarkets+`
run_policy:
  - name: p1
    markets: [us_stock]
    universe: {symbols: [AAPL, MSFT]}
  - name: p2
    universe:
      future: {product: rb, mode: chain, depth: 3, min_days: 5}
      filters: [{name: AgeFilter, min: 30}]
`)
	if err != nil {
		t.Fatal(err)
	}
	cfg := snapshot.View()
	if got := cfg.RunPolicy[0].Universe; got == nil || got.ProducerKind() != "symbols" || !reflect.DeepEqual(got.Symbols, []string{"AAPL", "MSFT"}) {
		t.Fatalf("symbols universe = %+v", got)
	}
	fut := cfg.RunPolicy[1].Universe
	if fut == nil || fut.ProducerKind() != "future" || fut.Future.Mode != FutureModeChain || fut.Future.Depth != 3 ||
		fut.Future.MinDays != 5 || !reflect.DeepEqual(fut.Future.FutureProducts(), []string{"rb"}) || len(fut.Filters) != 1 {
		t.Fatalf("future universe = %+v / %+v", fut, fut.Future)
	}
}

func TestMarketUniverseAndPolicyOverride(t *testing.T) {
	snapshot, err := loadMarketsYAML(t, `
markets:
  crypto:
    venue: binance
    type: linear
    universe: {top_by: quote, max: 20, min_value: 1e6, back_period: 7d}
  us_stock:
    data: eodhd
    broker: longbridge
    universe: {index: 000300.SH, top_by: amount, max: 50}
base_currency: USD
run_policy:
  - name: plain
  - name: own
    universe: {symbols: [AAPL]}
`)
	if err != nil {
		t.Fatal(err)
	}
	cfg := snapshot.View()
	crypto := cfg.Markets["crypto"].Universe
	if crypto == nil || crypto.ProducerKind() != "listed" || crypto.TopBy != TopByQuote || crypto.Max != 20 || crypto.MinValue != 1e6 || crypto.BackPeriod != "7d" {
		t.Fatalf("crypto universe = %+v", crypto)
	}
	if got := cfg.Markets["us_stock"].Universe; got.ProducerKind() != "index" || got.Index != "000300.SH" {
		t.Fatalf("us_stock universe = %+v", got)
	}
	// a policy's universe overrides the market's, otherwise the market's applies
	if got := cfg.UniverseOf(cfg.RunPolicy[0], "us_stock"); got != cfg.Markets["us_stock"].Universe {
		t.Fatalf("UniverseOf(plain) = %+v, want the market's", got)
	}
	if got := cfg.UniverseOf(cfg.RunPolicy[1], "us_stock"); got != cfg.RunPolicy[1].Universe {
		t.Fatalf("UniverseOf(own) = %+v, want the policy's", got)
	}
	if got := cfg.UniverseOf(nil, "none"); got != nil {
		t.Fatalf("UniverseOf of an unknown market = %+v", got)
	}
}

func TestUniverseRejectsInvalidConfigs(t *testing.T) {
	cases := []struct{ name, universe, want string }{
		{"unknown key", `{symbol: [AAPL]}`, `markets.us_stock.universe: unknown key "symbol", expected: symbols, index, future, producer, args, top_by, max, min_value, back_period, filters`},
		{"two producers", `{symbols: [AAPL], index: 000300.SH}`, `markets.us_stock.universe: set at most one producer, got symbols and index`},
		{"three producers", `{symbols: [AAPL], index: X, future: {product: rb}}`, `set at most one producer, got symbols and index and future`},
		{"producer and future", `{producer: Mine, future: {product: rb}}`, `set at most one producer, got future and producer`},
		{"args without producer", `{args: {a: 1}}`, `markets.us_stock.universe.args needs ` + "`producer`"},
		{"unknown top_by", `{top_by: turnover}`, `markets.us_stock.universe.top_by: unknown ranking "turnover", expected one of: amount, quote, volume`},
		{"negative max", `{top_by: amount, max: -1}`, `max and min_value must not be negative`},
		{"min_value without top_by", `{min_value: 5}`, `min_value and back_period need top_by`},
		{"bad back_period", `{top_by: amount, back_period: 20x}`, `markets.us_stock.universe.back_period: bad period "20x"`},
		{"unknown future key", `{future: {product: rb, roll: auto}}`, `markets.us_stock.universe.future: unknown key "roll"`},
		{"future without product", `{future: {mode: main}}`, `markets.us_stock.universe.future: ` + "`product`"},
		{"unknown future mode", `{future: {product: rb, mode: front}}`, `markets.us_stock.universe.future.mode: unknown mode "front", expected one of: main, chain`},
		{"depth in main mode", `{future: {product: rb, depth: 2}}`, `depth and min_days apply to mode chain only`},
		{"nameless filter", `{filters: [{limit: 3}]}`, `markets.us_stock.universe.filters[0]: a filter name is required`},
		{"blank symbol", `{symbols: ["AAPL", " "]}`, `markets.us_stock.universe.symbols[1]: an instrument name is required`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			_, err := loadMarketsYAML(t, "markets:\n  us_stock:\n    data: eodhd\n    broker: longbridge\n    universe: "+c.universe+"\nbase_currency: USD\n")
			if err == nil || !strings.Contains(err.Short(), c.want) {
				t.Fatalf("got %v, want an error containing %q", err, c.want)
			}
		})
	}
	// the same rules apply to a policy's universe, with the policy path
	_, err := loadMarketsYAML(t, universeMarkets+"run_policy:\n  - name: p\n  - name: q\n    universe: {top_by: nope}\n")
	if err == nil || !strings.Contains(err.Short(), `run_policy[1].universe.top_by: unknown ranking "nope"`) {
		t.Fatalf("policy universe error = %v", err)
	}
}

func TestUniverseCloneIsDeep(t *testing.T) {
	src := &UniverseConfig{Symbols: []string{"A"}, Args: map[string]interface{}{"k": []interface{}{1}},
		Future:  &FutureUniverseConfig{Product: "rb", Products: []string{"hc"}},
		Filters: []*CommonPairFilter{{Name: "AgeFilter", Items: map[string]interface{}{"min": 1}}}}
	dst := src.Clone()
	dst.Symbols[0], dst.Future.Products[0], dst.Filters[0].Items["min"] = "B", "x", 9
	if src.Symbols[0] != "A" || src.Future.Products[0] != "hc" || src.Filters[0].Items["min"] != 1 {
		t.Fatalf("Clone shares memory with the source: %+v", src)
	}
	market := &MarketConfig{Venue: "binance", Universe: src}
	if cp := market.Clone(); cp.Universe == src || cp.Universe.Symbols[0] != "A" {
		t.Fatal("MarketConfig.Clone must copy the universe")
	}
	policy := &RunPolicyConfig{Name: "p", Universe: src}
	if cp := policy.Clone(); cp.Universe == src {
		t.Fatal("RunPolicyConfig.Clone must copy the universe")
	}
	if got := (*UniverseConfig)(nil).Clone(); got != nil {
		t.Fatalf("nil Clone = %v", got)
	}
}

func TestStaticPairsPerPolicy(t *testing.T) {
	cases := []struct {
		name        string
		cfg         *Config
		pairs       []string
		wantDynamic bool
	}{
		{"nothing", &Config{}, nil, false},
		{"global pairs", &Config{Pairs: []string{"A", "B"}}, []string{"A", "B"}, false},
		{"policy pairs only", &Config{RunPolicy: []*RunPolicyConfig{{Pairs: []string{"A"}}}}, []string{"A"}, false},
		{"policy without pairs next to one with", &Config{RunPolicy: []*RunPolicyConfig{{Pairs: []string{"A"}}, {Name: "x"}}}, []string{"A"}, true},
		{"global pairs cover a policy without pairs", &Config{Pairs: []string{"A"}, RunPolicy: []*RunPolicyConfig{{Name: "x"}}}, []string{"A"}, false},
		{"a policy universe is dynamic even with global pairs", &Config{Pairs: []string{"A"}, RunPolicy: []*RunPolicyConfig{{Name: "x", Universe: &UniverseConfig{}}}}, []string{"A"}, true},
	}
	for _, c := range cases {
		pairs, dynamic := c.cfg.StaticPairs()
		if !reflect.DeepEqual(pairs, c.pairs) || dynamic != c.wantDynamic {
			t.Errorf("%s: StaticPairs = %v, %v; want %v, %v", c.name, pairs, dynamic, c.pairs, c.wantDynamic)
		}
	}
}
