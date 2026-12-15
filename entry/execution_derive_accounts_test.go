package entry

import (
	"github.com/banbox/banbot/entry/preflight"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

// accountsSpec loads a bot configuration for the multi-account derivation tests.
func accountsSpec(t *testing.T, body string) *config.Spec {
	t.Helper()
	if !strings.Contains(body, "run_policy:") {
		body += "run_policy:\n  - {name: Demo}\n"
	}
	spec, err := config.LoadSpec(liveLoad(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: body}), false)
	if err != nil {
		t.Fatal(err)
	}
	return spec
}

func declIDs(d *tsExecutionDecl) []string {
	ids := make([]string, 0, len(d.Instruments))
	for _, i := range d.Instruments {
		ids = append(ids, i.ID)
	}
	return ids
}

const twoVenueMarkets = `markets:
  crypto: {venue: binance, type: spot, profile: crypto, quote: USDT}
  us_stock: {data: eodhd, broker: longbridge, asset: [stock, etf]}
venues: {eodhd: {api_key: tok}}
base_currency: USD
fx_rates: {USDT/USD: 1}
`

// The derivation of an account follows the venue session the account is bound to (config.BindAccount): its markets
// select the pairs, the settlement currency and the capital, whichever way the pairs are written.
func TestDerivedExecutionOfAccountFollowsItsVenueSession(t *testing.T) {
	cases := []struct {
		name, body string
		want       map[string]struct {
			ids, settle string
			capital     float64
		}
		problems string // account -> code, "account:code" joined by ","
	}{
		{
			name: "single venue",
			body: "env: prod\nmarkets: {crypto: {venue: binance, type: spot, profile: crypto, quote: USDT}}\nbase_currency: USDT\npairs: [BTC/USDT, ETH/USDT]\nwallet_amounts: {USDT: 5000}\naccounts: {main: {prod: {api_key: a, api_secret: b}}}\n",
			want: map[string]struct {
				ids, settle string
				capital     float64
			}{"main": {"BTC/USDT,ETH/USDT", "USDT", 5000}},
		},
		{
			name: "two venues, two currencies, one account-less policy and the shared pair list",
			body: "env: prod\n" + twoVenueMarkets + "wallet_amounts: {USDT: 5000, USD: 20000}\npairs: [BTC/USDT, ETH/USDT, AAPL.US, MSFT.US]\n" +
				"accounts: {crypto_acc: {venue: binance, prod: {api_key: a, api_secret: b}}, stock_acc: {venue: longbridge, prod: {api_key: a, api_secret: b, token: c}}}\n",
			want: map[string]struct {
				ids, settle string
				capital     float64
			}{
				"crypto_acc": {"BTC/USDT,ETH/USDT", "USDT", 5000},
				"stock_acc":  {"AAPL.US,MSFT.US", "USD", 20000},
			},
		},
		{
			name: "two venues, only the stock capital is written",
			body: "env: prod\n" + twoVenueMarkets + "wallet_amounts: {USD: 20000}\npairs: [BTC/USDT, AAPL.US]\n" +
				"accounts: {crypto_acc: {venue: binance, prod: {api_key: a, api_secret: b}}, stock_acc: {venue: longbridge, prod: {api_key: a, api_secret: b, token: c}}}\n",
			want: map[string]struct {
				ids, settle string
				capital     float64
			}{
				"crypto_acc": {"BTC/USDT", "USDT", 0},
				"stock_acc":  {"AAPL.US", "USD", 20000},
			},
			problems: "crypto_acc:execution_capital_missing",
		},
		{
			name: "label@name and per-market policies",
			body: "env: dry_run\n" + twoVenueMarkets + "wallet_amounts: {USDT: 5000, USD: 20000}\npairs: [crypto@BTC/USDT, us_stock@AAPL.US]\n" +
				"accounts: {crypto_acc: {venue: binance}, stock_acc: {venue: longbridge}}\n",
			want: map[string]struct {
				ids, settle string
				capital     float64
			}{
				"crypto_acc": {"BTC/USDT", "USDT", 5000},
				"stock_acc":  {"AAPL.US", "USD", 20000},
			},
		},
		{
			name: "same venue spot and linear, own capital per account",
			body: "env: prod\nbase_currency: USDT\nmarkets: {spot: {venue: binance, type: spot, profile: crypto}, perp: {venue: binance, type: linear, profile: crypto}}\n" +
				"pairs: [BTC/USDT, BTC/USDT:USDT]\naccounts: {cash: {market_type: spot, wallet_amounts: {USDT: 3000}, prod: {api_key: a, api_secret: b}}, fut: {market_type: linear, wallet_amounts: {USDT: 2000}, prod: {api_key: a, api_secret: b}}}\n",
			want: map[string]struct {
				ids, settle string
				capital     float64
			}{
				"cash": {"BTC/USDT", "USDT", 3000},
				"fut":  {"BTC/USDT:USDT", "USDT", 2000},
			},
		},
		{
			name: "same venue spot and linear sharing one top-level amount is refused in prod",
			body: "env: prod\nbase_currency: USDT\nmarkets: {spot: {venue: binance, type: spot, profile: crypto}, perp: {venue: binance, type: linear, profile: crypto}}\n" +
				"wallet_amounts: {USDT: 5000}\npairs: [BTC/USDT, BTC/USDT:USDT]\naccounts: {cash: {market_type: spot, prod: {api_key: a, api_secret: b}}, fut: {market_type: linear, prod: {api_key: a, api_secret: b}}}\n",
			want: map[string]struct {
				ids, settle string
				capital     float64
			}{
				"cash": {"BTC/USDT", "USDT", 5000},
				"fut":  {"BTC/USDT:USDT", "USDT", 5000},
			},
			problems: "cash:execution_capital_shared,fut:execution_capital_shared",
		},
		{
			name: "same venue spot and linear in dry_run: each paper account starts with the amount",
			body: "env: dry_run\nbase_currency: USDT\nmarkets: {spot: {venue: binance, type: spot, profile: crypto}, perp: {venue: binance, type: linear, profile: crypto}}\n" +
				"wallet_amounts: {USDT: 5000}\npairs: [BTC/USDT, BTC/USDT:USDT]\naccounts: {cash: {market_type: spot}, fut: {market_type: linear}}\n",
			want: map[string]struct {
				ids, settle string
				capital     float64
			}{
				"cash": {"BTC/USDT", "USDT", 5000},
				"fut":  {"BTC/USDT:USDT", "USDT", 5000},
			},
		},
		{
			name: "policy restricted by markets and account",
			body: "env: dry_run\n" + twoVenueMarkets + "wallet_amounts: {USDT: 5000, USD: 20000}\npairs: [BTC/USDT, AAPL.US]\n" +
				"accounts: {crypto_acc: {venue: binance}, stock_acc: {venue: longbridge}}\n" +
				"run_policy:\n  - {name: a, markets: [crypto], account: crypto_acc, engine: time_series}\n  - {name: b, markets: [us_stock], pairs: [MSFT.US, TSLA.US], account: stock_acc, engine: time_series}\n",
			want: map[string]struct {
				ids, settle string
				capital     float64
			}{
				"crypto_acc": {"BTC/USDT", "USDT", 5000},
				"stock_acc":  {"MSFT.US,TSLA.US", "USD", 20000},
			},
		},
		{
			name: "explicit execution.instruments override: the top-level list is filtered per session, accounts.<name>.instruments is taken as written",
			body: "env: dry_run\n" + twoVenueMarkets + "wallet_amounts: {USDT: 5000, USD: 20000}\npairs: [BTC/USDT]\n" +
				"accounts: {crypto_acc: {venue: binance}, stock_acc: {venue: longbridge, instruments: {9: {id: AAPL.US, version: v1, valuation: spot, settlement_currency: USD, quantity_step: '1', price_tick: '0.01', contract_size: '1', money_scale: 2}}}}\n" +
				"execution:\n  instruments:\n    1: {id: 'ETH/USDT', version: v1, valuation: spot, settlement_currency: USDT, quantity_step: '0.001', price_tick: '0.01', contract_size: '1', money_scale: 8}\n",
			want: map[string]struct {
				ids, settle string
				capital     float64
			}{
				"crypto_acc": {"ETH/USDT,BTC/USDT", "USDT", 5000},
				"stock_acc":  {"AAPL.US", "USD", 20000},
			},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			spec := accountsSpec(t, tc.body)
			decls, byAccount, err := resolveTimeSeriesAccounts(spec)
			if err != nil {
				t.Fatal(err)
			}
			var found []string
			for account, issues := range byAccount {
				for _, issue := range issues {
					found = append(found, account+":"+issue.Code)
				}
			}
			slices.Sort(found)
			if got := strings.Join(found, ","); got != tc.problems {
				t.Fatalf("problems %q, want %q (%+v)", got, tc.problems, byAccount)
			}
			for account, want := range tc.want {
				d := decls[account]
				if d == nil {
					t.Fatalf("no declaration for %s", account)
				}
				if got := strings.Join(declIDs(d), ","); got != want.ids || d.Settlement != want.settle || d.Capital != want.capital {
					t.Fatalf("%s: instruments %q settle %q capital %v, want %q %q %v", account, got, d.Settlement, d.Capital, want.ids, want.settle, want.capital)
				}
			}
			if len(decls) != len(tc.want) {
				t.Fatalf("declared accounts %d, want %d", len(decls), len(tc.want))
			}
		})
	}
}

// `tool check-account` finds the ledger of an embedded account at its derived (or written) store, and an absent file
// is no ledger.
func TestLedgerStoreExistsFollowsTheEmbeddedStorePath(t *testing.T) {
	spec := accountsSpec(t, "env: prod\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\npairs: ['BTC/USDT:USDT']\nwallet_amounts: {USDT: 1000}\nexecution: {live_provider: test-embedded-private}\naccounts: {acc: {venue: binance}}\n")
	path := ledgerStorePath(spec, "acc")
	if !strings.HasSuffix(path, "/ledgers/prod/binance-linear/acc/ledger.db") {
		t.Fatalf("embedded store path = %q", path)
	}
	if ledgerStoreExists(spec, "acc") {
		t.Fatal("no file, no ledger")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		t.Fatal(err)
	}
	if ledgerStoreExists(spec, "acc") {
		t.Fatal("a directory without the file is no ledger")
	}
	if err := os.WriteFile(path, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if !ledgerStoreExists(spec, "acc") {
		t.Fatal("the store file is the ledger")
	}
}

// The existence of a ledger comes from the data directory unless the caller states it; the report says which.
func TestWithLedgerLookupSource(t *testing.T) {
	spec := accountsSpec(t, "env: prod\nmarkets: {crypto: {venue: binance, type: linear}}\nbase_currency: USDT\npairs: ['BTC/USDT:USDT']\nwallet_amounts: {USDT: 1000}\nexecution: {live_provider: test-embedded-private}\naccounts: {acc: {venue: binance}}\n")
	byDir := withLedgerLookup(spec, preflight.AccountsOptions{})
	if byDir.LedgerSource != preflight.LedgerSourceDataDir || byDir.LedgerExists("acc") {
		t.Fatalf("data directory lookup: %+v", byDir.LedgerSource)
	}
	stated := withLedgerLookup(spec, preflight.AccountsOptions{LedgerExists: func(string) bool { return true }})
	if stated.LedgerSource != preflight.LedgerSourceFlag || !stated.LedgerExists("acc") {
		t.Fatalf("stated: %+v", stated.LedgerSource)
	}
}
