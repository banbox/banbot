package entry

import (
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

func deriveSpec(t *testing.T, extra string) *config.Spec {
	t.Helper()
	body := "env: dry_run\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\npairs: ['BTC/USDT:USDT', 'ETH/USDT:USDT']\nwallet_amounts: {USDT: 1000}\n" + extra
	spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}), false)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func deriveOne(t *testing.T, extra, account string) (*tsExecutionDecl, []config.Issue) {
	spec := deriveSpec(t, extra)
	return resolveTSExecution(spec, spec.View(), account)
}

func issueCodes(issues []config.Issue) string {
	codes := make([]string, 0, len(issues))
	for _, issue := range issues {
		codes = append(codes, issue.Code)
	}
	return strings.Join(codes, ",")
}

func TestDerivedExecutionFormulas(t *testing.T) {
	d, issues := deriveOne(t, "leverage: 3\naccounts: {default: {}}\n", "default")
	if len(issues) != 0 {
		t.Fatalf("plain config has issues: %+v", issues)
	}
	e := d.Execution
	if e.MarginRate.String() != "0.33333334" || e.MaxAccountMargin.String() != "1000" || e.MaxVirtualGross.String() != "3000" || e.StrategyGrossLimit.String() != "3000" {
		t.Fatalf("derived caps: %+v", e)
	}
	if len(d.Instruments) != 2 || !d.Instruments[0].Derived || d.Instruments[0].SID >= 0 || d.Instruments[0].ID != "BTC/USDT:USDT" {
		t.Fatalf("derived instruments: %+v", d.Instruments)
	}
	if d.Settlement != "USDT" || d.Capital != 1000 || d.Sources["instruments"] != SourceDerived {
		t.Fatalf("settlement/capital/sources: %s %v %v", d.Settlement, d.Capital, d.Sources)
	}
	if !strings.HasSuffix(filepath.ToSlash(d.Execution.StorePath), "execution/ledgers/dry_run/binance-linear/default/ledger.db") {
		t.Fatalf("store path %q", d.Execution.StorePath)
	}
	if policy, _ := d.PredictedFunding("dry_run"); policy != "venue-rate" {
		t.Fatalf("dry_run perpetual funding %q", policy)
	}
	if policy, _ := d.PredictedFunding("prod"); policy != "required-stream" {
		t.Fatalf("prod perpetual funding %q", policy)
	}
}

// margin_rate x leverage must reach 1 for every leverage the Hub's own check accepts.
func TestDerivedMarginRateCoversLeverage(t *testing.T) {
	for leverage := 1; leverage <= 125; leverage++ {
		d, issues := deriveOne(t, "leverage: "+itoa(leverage)+"\naccounts: {default: {}}\n", "default")
		if len(issues) != 0 {
			t.Fatalf("leverage %d: %+v", leverage, issues)
		}
		rate, _ := d.Execution.MarginRate.Float64()
		if rate*float64(leverage) < 1 || rate > 1 {
			t.Fatalf("leverage %d: margin_rate %v", leverage, rate)
		}
	}
}

func itoa(v int) string { return strconv.Itoa(v) }

func TestDerivedExecutionExplicitValuesWin(t *testing.T) {
	d, issues := deriveOne(t, "leverage: 2\naccounts: {default: {}}\nexecution: {margin_rate: '0.5', max_virtual_gross: '1500', max_account_margin: '700'}\n", "default")
	if len(issues) != 0 {
		t.Fatalf("%+v", issues)
	}
	if d.Execution.MarginRate.String() != "0.5" || d.Execution.MaxVirtualGross.String() != "1500" || d.Execution.MaxAccountMargin.String() != "700" || d.Execution.StrategyGrossLimit.String() != "2000" {
		t.Fatalf("explicit values must override only themselves: %+v", d.Execution)
	}
	if d.Sources["margin_rate"] != SourceConfig || d.Sources["strategy_gross_limit"] != SourceDerived {
		t.Fatalf("sources %v", d.Sources)
	}
}

func TestDerivedExecutionIssues(t *testing.T) {
	cases := []struct{ name, extra, code string }{
		{"margin", "accounts: {default: {}}\nexecution: {margin_rate: '2'}\n", "execution_margin_rate_invalid"},
		{"limit", "accounts: {default: {}}\nexecution: {max_virtual_gross: '0'}\n", "execution_limit_invalid"},
		{"leverage", "leverage: 5\naccounts: {default: {}}\nexecution: {margin_rate: '0.1'}\n", "execution_margin_rate_invalid"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, issues := deriveOne(t, tc.extra, "default")
			if !strings.Contains(issueCodes(issues), tc.code) {
				t.Fatalf("want %s, got %+v", tc.code, issues)
			}
		})
	}
}

func TestDerivedExecutionDistinctStores(t *testing.T) {
	spec := deriveSpec(t, "accounts: {a: {}, b: {}}\n")
	a, _ := resolveTSExecution(spec, spec.View(), "a")
	b, _ := resolveTSExecution(spec, spec.View(), "b")
	if a.Execution.StorePath == b.Execution.StorePath {
		t.Fatalf("accounts share a store: %s", a.Execution.StorePath)
	}
	if a.Execution.SenderLeaseDir != b.Execution.SenderLeaseDir {
		t.Fatal("leases are keyed by account inside one directory")
	}
}

// The minimal bot configuration printed in the user guide (both languages, identical) validates for a live run, and
// the engine derives the declaration the guide states.
func TestDocumentedMinimalBotConfigIsValid(t *testing.T) {
	var blocks []string
	for _, lang := range []string{"zh-CN", "en-US"} {
		raw, err := os.ReadFile(filepath.Join("..", "bandoc", lang, "guide", "execution.md"))
		if err != nil {
			t.Fatal(err)
		}
		start := strings.Index(string(raw), "```yaml\nenv: dry_run\nmarkets:")
		if start < 0 {
			t.Fatalf("%s: minimal configuration block missing", lang)
		}
		body := string(raw)[start+len("```yaml\n"):]
		blocks = append(blocks, body[:strings.Index(body, "```")])
	}
	if blocks[0] != blocks[1] {
		t.Fatal("the minimal configuration differs between the languages")
	}
	spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: blocks[0]}), false)
	if err != nil {
		t.Fatal(err)
	}
	res := InspectLiveRunSpec(spec, InspectOptions{SkipStrategyNames: true})
	if len(res.Execution) != 1 || res.Execution[0].MaxVirtualGross != "3000" {
		t.Fatalf("documented configuration: %+v problems=%+v", res.Execution, res.Problems)
	}
	for _, p := range res.Problems {
		if p.Severity == "error" {
			t.Fatalf("documented configuration has a problem: %+v", p)
		}
	}
}

// One account drives one venue session (accounts.<name>.market_type): of a shared pair list each account trades
// the pairs of its market type, and the ledgers of the accounts never share a file, whatever the venue, the market
// type and the environment.
func TestDerivedExecutionOfSpotAndLinearAccountsOfOneVenue(t *testing.T) {
	spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: "env: dry_run\nbase_currency: USDT\n" +
		"markets: {spot: {venue: binance, type: spot, profile: crypto}, perp: {venue: binance, type: linear, profile: crypto}}\n" +
		"accounts: {cash: {market_type: spot}, fut: {market_type: linear}}\n" +
		"pairs: ['BTC/USDT', 'ETH/USDT', 'BTC/USDT:USDT']\nwallet_amounts: {USDT: 1000}\n"}), false)
	if err != nil {
		t.Fatal(err)
	}
	cash, issues := resolveTSExecution(spec, spec.View(), "cash")
	if len(issues) != 0 {
		t.Fatal(issues)
	}
	fut, issues := resolveTSExecution(spec, spec.View(), "fut")
	if len(issues) != 0 {
		t.Fatal(issues)
	}
	ids := func(d *tsExecutionDecl) string {
		var out []string
		for _, i := range d.Instruments {
			out = append(out, i.ID)
		}
		return strings.Join(out, ",")
	}
	if ids(cash) != "BTC/USDT,ETH/USDT" || ids(fut) != "BTC/USDT:USDT" {
		t.Fatalf("instruments by market type: cash=%s fut=%s", ids(cash), ids(fut))
	}
	if cash.Execution.StorePath == fut.Execution.StorePath || !strings.Contains(filepath.ToSlash(cash.Execution.StorePath), "binance-spot/cash/") || !strings.Contains(filepath.ToSlash(fut.Execution.StorePath), "binance-linear/fut/") {
		t.Fatalf("stores: %s %s", cash.Execution.StorePath, fut.Execution.StorePath)
	}
	// the same account name on another venue, or in another environment, is another ledger
	other := func(env, venue, typ string) string {
		s, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(filepath.Dir(cash.Execution.StorePath))))), ConfigData: "env: " + env + "\nbase_currency: USDT\n" +
			"markets: {m: {venue: " + venue + ", type: " + typ + "}}\naccounts: {cash: {}}\npairs: ['BTC/USDT']\nwallet_amounts: {USDT: 1000}\n"}), false)
		if err != nil {
			t.Fatal(err)
		}
		d, _ := resolveTSExecution(s, s.View(), "cash")
		return d.Execution.StorePath
	}
	seen := map[string]string{cash.Execution.StorePath: "dry_run binance spot"}
	for _, c := range [][3]string{{"dry_run", "bybit", "spot"}, {"test", "binance", "spot"}} {
		p := other(c[0], c[1], c[2])
		if prev, ok := seen[p]; ok {
			t.Fatalf("%v shares the ledger of %s: %s", c, prev, p)
		}
		seen[p] = strings.Join(c[:], " ")
	}
}

func TestDerivedExecutionOfTwoVenuesKeepsOneLedgerEach(t *testing.T) {
	spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: "env: dry_run\nbase_currency: USDT\n" +
		"markets: {bn: {venue: binance, type: linear, profile: crypto}, by: {venue: bybit, type: linear, profile: crypto}}\n" +
		"accounts: {bn: {venue: binance}, by: {venue: bybit}}\npairs: ['BTC/USDT:USDT']\nwallet_amounts: {USDT: 1000}\n"}), false)
	if err != nil {
		t.Fatal(err)
	}
	a, ia := resolveTSExecution(spec, spec.View(), "bn")
	b, ib := resolveTSExecution(spec, spec.View(), "by")
	if len(ia)+len(ib) != 0 || a.Execution.StorePath == b.Execution.StorePath {
		t.Fatalf("issues %v %v, stores %s %s", ia, ib, a.Execution.StorePath, b.Execution.StorePath)
	}
}
