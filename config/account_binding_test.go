package config

import (
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banexg/errs"
)

// loadBindYAML loads a configuration with base_currency set and the account section appended.
func loadBindYAML(t *testing.T, body string) (*Spec, *errs.Error) {
	t.Helper()
	return loadMarketsYAML(t, "base_currency: USDT\n"+body)
}

const bindMarketsOneVenue = `
markets:
  perp: {venue: binance, type: linear, profile: crypto}
`
const bindMarketsTwoVenues = `
markets:
  bn: {venue: binance, type: linear, profile: crypto}
  by: {venue: bybit, type: linear, profile: crypto}
`
const bindMarketsSameVenue = `
markets:
  spot: {venue: binance, type: spot, profile: crypto}
  perp: {venue: binance, type: linear, profile: crypto}
`

// One account drives one venue session: BindAccount resolves it from the account's venue and market_type, else
// from the only session of the markets, and every other case is a typed refusal with the path to fix.
func TestBindAccount(t *testing.T) {
	cases := []struct {
		name, yaml, account string
		// want: "venue/type/labels" of the binding, or "" when a refusal is expected
		want      string
		code      string
		field     string
		msgPrefix string
		// load: the configuration load refuses it (code and field as given) before any binding
		load bool
	}{
		{name: "single venue binds a bare account", yaml: bindMarketsOneVenue + "accounts: {default: {}}", account: "default", want: "binance/linear/perp"},
		{name: "an undeclared account is a bare one", yaml: bindMarketsOneVenue, account: "default", want: "binance/linear/perp"},
		{name: "two venues, bare account", yaml: bindMarketsTwoVenues + "accounts: {default: {}}", account: "default", code: CodeAccountVenue, field: "accounts.default.venue", msgPrefix: "accounts.default.venue is required"},
		{name: "two venues, undeclared account", yaml: bindMarketsTwoVenues, account: "default", code: CodeAccountVenue, field: "accounts.default.venue"},
		{name: "two venues, one account per venue", yaml: bindMarketsTwoVenues + "accounts: {a: {venue: binance}, b: {venue: bybit}}", account: "b", want: "bybit/linear/by"},
		{name: "venue without a market", yaml: bindMarketsTwoVenues + "accounts: {a: {venue: okx}}", account: "a", code: CodeAccountVenue, field: "accounts.a.venue", load: true},
		{name: "same venue two types, bare", yaml: bindMarketsSameVenue + "accounts: {a: {venue: binance}}", account: "a", code: CodeAccountMarketType, field: "accounts.a.market_type", msgPrefix: "accounts.a.market_type is required"},
		{name: "same venue two types, spot", yaml: bindMarketsSameVenue + "accounts: {a: {market_type: spot}}", account: "a", want: "binance/spot/spot"},
		{name: "same venue two types, linear", yaml: bindMarketsSameVenue + "accounts: {a: {venue: binance, market_type: linear}}", account: "a", want: "binance/linear/perp"},
		{name: "market type no market has", yaml: bindMarketsTwoVenues + "accounts: {a: {venue: binance, market_type: spot}}", account: "a", code: CodeAccountMarketType, field: "accounts.a.market_type", load: true},
		{name: "market type picks the venue", yaml: "markets:\n  s: {venue: bybit, type: spot, profile: crypto}\n  p: {venue: binance, type: linear, profile: crypto}\naccounts: {a: {market_type: spot}}", account: "a", want: "bybit/spot/s"},
		{name: "market type of two venues stays ambiguous", yaml: bindMarketsTwoVenues + "accounts: {a: {market_type: linear}}", account: "a", code: CodeAccountVenue, field: "accounts.a.venue"},
		{name: "unknown market type value", yaml: bindMarketsOneVenue + "accounts: {a: {market_type: swap}}", account: "a", code: CodeMarketTypeUnknown, field: "accounts.a.market_type", load: true},
		{name: "markets of one type share a session", yaml: "markets:\n  a: {venue: binance, type: linear, profile: crypto, quote: [USDT]}\n  b: {venue: binance, type: linear, profile: crypto, quote: [USDC]}\naccounts: {x: {}}", account: "x", want: "binance/linear/a,b"},
		{name: "options split the session", yaml: "markets:\n  a: {venue: binance, type: linear, profile: crypto}\n  b: {venue: binance, type: linear, profile: crypto, options: {timeout: 5}}\naccounts: {x: {}}", account: "x", code: CodeAccountSession, field: "accounts.x.market_type"},
		{name: "contract kind splits the session", yaml: "markets:\n  a: {venue: binance, type: linear, profile: crypto, kind: [perp]}\n  b: {venue: binance, type: linear, profile: crypto, kind: [future]}\naccounts: {x: {}}", account: "x", code: CodeAccountSession, field: "accounts.x.market_type"},
		{name: "a market without broker opens no session", yaml: "markets:\n  a: {venue: binance, type: linear, profile: crypto}\n  c: {data: tushare, profile: cn_stock}\naccounts: {x: {}}", account: "x", want: "binance/linear/a"},
		{name: "default type and explicit type are two types", yaml: "markets:\n  a: {venue: binance, profile: crypto}\n  b: {venue: binance, type: linear, profile: crypto}\naccounts: {x: {}}", account: "x", code: CodeAccountMarketType, field: "accounts.x.market_type"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec, err := loadBindYAML(t, tc.yaml)
			if tc.load {
				issues := IssuesOf(err)
				if len(issues) != 1 || issues[0].Code != tc.code || issues[0].Field != tc.field {
					t.Fatalf("load refusal = %v, want %s at %s", err, tc.code, tc.field)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			binding, issue := spec.View().BindAccount(tc.account)
			if tc.code != "" {
				if issue == nil || issue.Code != tc.code || issue.Field != tc.field || !strings.HasPrefix(issue.Message, tc.msgPrefix) || issue.Severity != SeverityError {
					t.Fatalf("issue = %+v, want %s at %s %q", issue, tc.code, tc.field, tc.msgPrefix)
				}
				return
			}
			if issue != nil {
				t.Fatalf("refused: %+v", issue)
			}
			if got := binding.Venue + "/" + binding.Type + "/" + strings.Join(binding.Labels, ","); got != tc.want {
				t.Fatalf("binding = %s, want %s", got, tc.want)
			}
		})
	}
}

// The venue of an account that names a market type only is written back by the configuration load, so every
// consumer of AccountConfig.Venue (credentials, session accounts) sees the bound venue.
func TestAccountMarketTypeBindsTheVenueAtLoad(t *testing.T) {
	spec, err := loadBindYAML(t, "markets:\n  s: {venue: bybit, type: spot, profile: crypto}\n  p: {venue: binance, type: linear, profile: crypto}\naccounts: {a: {market_type: LINEAR}}")
	if err != nil {
		t.Fatal(err)
	}
	account := spec.View().Accounts["a"]
	if account.Venue != "binance" || account.MarketType != "linear" {
		t.Fatalf("account = %+v", account)
	}
	if !account.TradesSession("binance", "linear") || account.TradesSession("binance", "spot") || account.TradesSession("bybit", "linear") {
		t.Fatal("TradesSession does not honor venue and market type")
	}
	bare := &AccountConfig{Venue: "binance"}
	if !bare.TradesSession("binance", "spot") || !bare.TradesSession("binance", "") || bare.TradesSession("bybit", "spot") {
		t.Fatal("an account without market_type trades every session of its venue")
	}
}

// Markets that no account of the run trades are data only, a warning per market, unless a run_policy runs on the
// market: then the policy could never trade and it is an error. None is reported when an account failed to bind
// (the refusal is the problem), and the sessions of one venue are told apart.
func TestBindAccountsReportsUntradedMarkets(t *testing.T) {
	spec, err := loadBindYAML(t, bindMarketsSameVenue+"accounts: {s: {market_type: spot}, p: {market_type: linear}}")
	if err != nil {
		t.Fatal(err)
	}
	cfg := spec.View()
	bindings, issues := cfg.BindAccounts([]string{"p", "s"})
	if len(bindings) != 2 || len(issues) != 0 {
		t.Fatalf("bindings %v issues %v", bindings, issues)
	}
	bindings, issues = cfg.BindAccounts([]string{"p"})
	if len(bindings) != 1 || len(issues) != 1 || issues[0].Code != CodeMarketWithoutAccount || issues[0].Field != "markets.spot" || issues[0].Severity != SeverityWarning {
		t.Fatalf("bindings %v issues %v", bindings, issues)
	}
	cfg.Policies = []*RunPolicyConfig{{Name: "S", Markets: []string{"perp"}}}
	_, issues = cfg.BindAccounts([]string{"p"})
	if len(issues) != 1 || issues[0].Severity != SeverityWarning {
		t.Fatalf("a policy on another market leaves the untraded one data only: %v", issues)
	}
	cfg.Policies = []*RunPolicyConfig{{Name: "S"}}
	_, issues = cfg.BindAccounts([]string{"p"})
	if len(issues) != 1 || issues[0].Code != CodeMarketWithoutAccount || issues[0].Severity != SeverityError {
		t.Fatalf("a policy on an untraded market is a config error: %v", issues)
	}
	cfg.Policies = nil
	cfg.Accounts["bare"] = &AccountConfig{}
	_, issues = cfg.BindAccounts([]string{"p", "bare"})
	if len(issues) != 1 || issues[0].Code != CodeAccountMarketType || issues[0].Field != "accounts.bare.market_type" {
		t.Fatalf("a refused account must not add market warnings: %v", issues)
	}
	codes := []string{CodeAccountMarketType, CodeAccountSession, CodeMarketWithoutAccount}
	if len(slices.Compact(slices.Clone(codes))) != 3 {
		t.Fatal("codes collide")
	}
}
