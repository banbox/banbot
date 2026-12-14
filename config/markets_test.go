package config

import (
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg/errs"
)

const marketsTestTypes = "spot, margin, linear, inverse, option"
const marketsTestAssets = "crypto, stock, etf, index, future, forex, cfd, bond"
const marketsTestKinds = "spot, perp, future, option"

func marketsTestVenues() string  { return strings.Join(venueNames(), ", ") }
func marketsTestBrokers() string { return strings.Join(brokerNames(), ", ") }
func marketsTestProfiles() string {
	return strings.Join(ruleProfileNames(), ", ")
}

// loadMarketsYAML loads a YAML document through the runtime entry point (files -> layers -> Config ->
// NormalizeRuntime), the path every command uses.
func loadMarketsYAML(t *testing.T, body string) (*Spec, *errs.Error) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "markets.yml")
	if err := os.WriteFile(path, []byte("time_start: '20240101'\ntime_end: '20240201'\n"+body), 0600); err != nil {
		t.Fatal(err)
	}
	return LoadRuntimeSpec(&LoadOptions{DataDir: dir, NoDefault: true, Configs: ArrString{path}})
}

// The registry facts the cases below rely on. They are asserted, so a registry change shows up here instead of
// as a confusing failure of an unrelated case.
func TestMarketsRegistryAndProfileFacts(t *testing.T) {
	venues, brokers, profiles := venueNames(), brokerNames(), ruleProfileNames()
	for _, name := range []string{"binance", "okx", "tushare", "eodhd", "longbridge", "china"} {
		if !slices.Contains(venues, name) || !venueKnown(name) {
			t.Fatalf("venue %q is not registered: %v", name, venues)
		}
	}
	for _, name := range []string{"binance", "okx", "longbridge"} {
		if !slices.Contains(brokers, name) {
			t.Fatalf("venue %q is not a broker: %v", name, brokers)
		}
	}
	for _, name := range []string{"tushare", "eodhd", "china"} {
		if slices.Contains(brokers, name) {
			t.Fatalf("data venue %q is listed as a broker", name)
		}
	}
	if venueKnown("nope") || venueKnown("") {
		t.Fatal("an unregistered venue is known")
	}
	if !slices.IsSorted(venues) || !slices.IsSorted(brokers) || !slices.IsSorted(profiles) {
		t.Fatal("venue or profile lists are not sorted: error messages would be unstable")
	}
	for _, name := range []string{"crypto", "cn_stock", "us_stock"} {
		if !slices.Contains(profiles, name) {
			t.Fatalf("rule profile %q is not embedded: %v", name, profiles)
		}
	}
	if strings.Join(MarketTypes, ", ") != marketsTestTypes || strings.Join(MarketAssets, ", ") != marketsTestAssets ||
		strings.Join(MarketKinds, ", ") != marketsTestKinds {
		t.Fatalf("market vocabularies changed: %v %v %v", MarketTypes, MarketAssets, MarketKinds)
	}
}

func TestNormalizeMarketsAcceptsValidConfigs(t *testing.T) {
	cases := []struct {
		name  string
		cfg   *Config
		check func(t *testing.T, cfg *Config)
	}{
		{
			name: "pegged currencies are normalized and never repeat the base",
			cfg: &Config{
				Markets:          map[string]*MarketConfig{"crypto": {Venue: "binance"}},
				BaseCurrency:     "usd",
				PeggedCurrencies: []string{" usdt ", "USDC", "usdt", "USD", ""},
			},
			check: func(t *testing.T, cfg *Config) {
				if !reflect.DeepEqual(cfg.PeggedCurrencies, []string{"USDT", "USDC"}) ||
					!reflect.DeepEqual(cfg.ParityCurrencies(), []string{"USD", "USDT", "USDC"}) {
					t.Fatalf("pegged %v parity %v", cfg.PeggedCurrencies, cfg.ParityCurrencies())
				}
			},
		},
		{
			name: "venue shorthand is data and broker",
			cfg: &Config{
				Markets:      map[string]*MarketConfig{"crypto": {Venue: " binance ", Type: " Linear "}},
				BaseCurrency: " usdt ",
			},
			check: func(t *testing.T, cfg *Config) {
				market := cfg.Markets["crypto"]
				if market.Venue != "binance" || market.Data != "" || market.Broker != "" ||
					market.DataVenue() != "binance" || market.TradeVenue() != "binance" {
					t.Fatalf("venue shorthand: %#v", market)
				}
				if market.Profile != "crypto" || market.Type != "linear" || cfg.BaseCurrency != "USDT" {
					t.Fatalf("defaults: profile %q type %q base %q", market.Profile, market.Type, cfg.BaseCurrency)
				}
				if !reflect.DeepEqual(cfg.TradeVenues(), []string{"binance"}) ||
					!reflect.DeepEqual(cfg.MarketLabels(), []string{"crypto"}) {
					t.Fatalf("venues %v labels %v", cfg.TradeVenues(), cfg.MarketLabels())
				}
			},
		},
		{
			name: "SingleMarket helper",
			cfg:  &Config{Markets: SingleMarket("crypto", "okx", "spot"), BaseCurrency: "USDT"},
			check: func(t *testing.T, cfg *Config) {
				want := &MarketConfig{Profile: "crypto", Venue: "okx", Type: "spot"}
				if !reflect.DeepEqual(cfg.Markets["crypto"], want) {
					t.Fatalf("market = %#v, want %#v", cfg.Markets["crypto"], want)
				}
			},
		},
		{
			name: "data with broker",
			cfg: &Config{
				Markets:      map[string]*MarketConfig{"us_stock": {Data: "eodhd", Broker: "longbridge"}},
				BaseCurrency: "USD",
			},
			check: func(t *testing.T, cfg *Config) {
				market := cfg.Markets["us_stock"]
				if market.DataVenue() != "eodhd" || market.TradeVenue() != "longbridge" || market.Venue != "" ||
					market.Profile != "us_stock" || market.Type != "" {
					t.Fatalf("data+broker market: %#v", market)
				}
				if !reflect.DeepEqual(cfg.TradeVenues(), []string{"longbridge"}) {
					t.Fatalf("trade venues = %v", cfg.TradeVenues())
				}
			},
		},
		{
			name: "data only market has no broker",
			cfg: &Config{
				Markets:      map[string]*MarketConfig{"cn_stock": {Data: "tushare"}},
				BaseCurrency: "CNY",
				Accounts:     map[string]*AccountConfig{"paper": {StakeRate: 2}},
			},
			check: func(t *testing.T, cfg *Config) {
				market := cfg.Markets["cn_stock"]
				if market.DataVenue() != "tushare" || market.TradeVenue() != "" || market.Profile != "cn_stock" {
					t.Fatalf("data-only market: %#v", market)
				}
				if len(cfg.TradeVenues()) != 0 {
					t.Fatalf("trade venues = %v", cfg.TradeVenues())
				}
				if account := cfg.Accounts["paper"]; account.Venue != "" || !account.TradesOn("tushare") {
					t.Fatalf("paper account of a research-only runtime was bound: %#v", account)
				}
			},
		},
		{
			name: "arbitrary label with explicit profile",
			cfg: &Config{
				Markets: map[string]*MarketConfig{
					"my_perps2": {Profile: " crypto ", Venue: "binance", Type: "linear"},
					"growth":    {Profile: "us_stock", Data: "eodhd"},
				},
				BaseCurrency: "USDT",
			},
			check: func(t *testing.T, cfg *Config) {
				if cfg.Markets["my_perps2"].Profile != "crypto" || cfg.Markets["growth"].Profile != "us_stock" {
					t.Fatalf("explicit profiles: %#v %#v", cfg.Markets["my_perps2"], cfg.Markets["growth"])
				}
				if !reflect.DeepEqual(cfg.MarketLabels(), []string{"growth", "my_perps2"}) {
					t.Fatalf("labels = %v", cfg.MarketLabels())
				}
			},
		},
		{
			name: "explicit profile overrides a label that is itself a profile",
			cfg: &Config{
				Markets:      map[string]*MarketConfig{"us_stock": {Profile: "hk_stock", Data: "eodhd"}},
				BaseCurrency: "HKD",
			},
			check: func(t *testing.T, cfg *Config) {
				if cfg.Markets["us_stock"].Profile != "hk_stock" {
					t.Fatalf("profile = %q", cfg.Markets["us_stock"].Profile)
				}
			},
		},
		{
			name: "base currency derived from the single market quote",
			cfg: &Config{Markets: map[string]*MarketConfig{
				"crypto": {Venue: "binance", Type: "linear", Quote: []string{" usdt ", "USDT", ""}, Settle: []string{"usdt"}},
			}},
			check: func(t *testing.T, cfg *Config) {
				market := cfg.Markets["crypto"]
				if cfg.BaseCurrency != "USDT" || !reflect.DeepEqual(market.Quote, []string{"USDT"}) ||
					!reflect.DeepEqual(market.Settle, []string{"USDT"}) {
					t.Fatalf("base %q quote %v settle %v", cfg.BaseCurrency, market.Quote, market.Settle)
				}
				if !reflect.DeepEqual(cfg.QuoteCurrencies(), []string{"USDT"}) {
					t.Fatalf("quote currencies = %v", cfg.QuoteCurrencies())
				}
			},
		},
		{
			name: "base currency derived when every market agrees on the first quote",
			cfg: &Config{Markets: map[string]*MarketConfig{
				"crypto": {Venue: "binance", Type: "linear", Quote: []string{"USDT"}},
				"spot":   {Profile: "crypto", Venue: "okx", Type: "spot", Quote: []string{"usdt"}},
				"growth": {Profile: "us_stock", Data: "eodhd"},
			}},
			check: func(t *testing.T, cfg *Config) {
				if cfg.BaseCurrency != "USDT" {
					t.Fatalf("base currency = %q", cfg.BaseCurrency)
				}
				if !reflect.DeepEqual(cfg.QuoteCurrencies(), []string{"USDT"}) {
					t.Fatalf("quote currencies = %v", cfg.QuoteCurrencies())
				}
			},
		},
		{
			name: "explicit base currency wins over market quotes",
			cfg: &Config{
				Markets: map[string]*MarketConfig{
					"crypto":   {Venue: "binance", Type: "linear", Quote: []string{"USDT"}},
					"us_stock": {Data: "eodhd", Broker: "longbridge", Quote: []string{"USD"}},
				},
				BaseCurrency: "usd",
			},
			check: func(t *testing.T, cfg *Config) {
				if cfg.BaseCurrency != "USD" {
					t.Fatalf("base currency = %q", cfg.BaseCurrency)
				}
				if !reflect.DeepEqual(cfg.QuoteCurrencies(), []string{"USD", "USDT"}) {
					t.Fatalf("quote currencies = %v", cfg.QuoteCurrencies())
				}
				if !reflect.DeepEqual(cfg.TradeVenues(), []string{"binance", "longbridge"}) {
					t.Fatalf("trade venues = %v", cfg.TradeVenues())
				}
			},
		},
		{
			name: "instrument filters are normalized",
			cfg: &Config{
				Markets: map[string]*MarketConfig{"crypto": {
					Venue: "binance", Type: "LINEAR",
					Asset: []string{" Crypto ", "crypto", ""}, Kind: []string{"PERP", "future", "perp"},
					Quote: []string{""}, Settle: nil,
				}},
				BaseCurrency: "USDT",
			},
			check: func(t *testing.T, cfg *Config) {
				market := cfg.Markets["crypto"]
				if !reflect.DeepEqual(market.Asset, []string{"crypto"}) || !reflect.DeepEqual(market.Kind, []string{"perp", "future"}) ||
					market.Quote != nil || market.Settle != nil || market.Type != "linear" {
					t.Fatalf("filters: %#v", market)
				}
			},
		},
		{
			name: "every market type, asset and kind is accepted",
			cfg: func() *Config {
				cfg := &Config{Markets: map[string]*MarketConfig{}, BaseCurrency: "USDT"}
				for _, marketType := range MarketTypes {
					cfg.Markets["m_"+marketType] = &MarketConfig{
						Profile: "crypto", Venue: "binance", Type: marketType,
						Asset: slices.Clone(MarketAssets), Kind: slices.Clone(MarketKinds),
					}
				}
				return cfg
			}(),
			check: func(t *testing.T, cfg *Config) {
				if len(cfg.Markets) != len(MarketTypes) {
					t.Fatalf("markets = %v", cfg.MarketLabels())
				}
				for _, marketType := range MarketTypes {
					market := cfg.Markets["m_"+marketType]
					if market.Type != marketType || !reflect.DeepEqual(market.Asset, MarketAssets) ||
						!reflect.DeepEqual(market.Kind, MarketKinds) {
						t.Fatalf("%s: %#v", marketType, market)
					}
				}
			},
		},
		{
			name: "venue options of a registered venue no market uses",
			cfg: &Config{
				Markets:      SingleMarket("crypto", "binance", "linear"),
				Venues:       map[string]map[string]interface{}{"okx": {"proxy": "no"}, "binance": nil},
				BaseCurrency: "USDT",
			},
			check: func(t *testing.T, cfg *Config) {
				if cfg.Venues["okx"]["proxy"] != "no" {
					t.Fatalf("venues = %#v", cfg.Venues)
				}
			},
		},
		{
			name: "policy markets default to every market and keep an explicit subset",
			cfg: &Config{
				Markets: map[string]*MarketConfig{
					"us_stock": {Data: "eodhd", Broker: "longbridge"},
					"crypto":   {Venue: "binance", Type: "linear"},
					"cn_stock": {Data: "tushare"},
				},
				BaseCurrency: "USD",
				Policies: []*RunPolicyConfig{
					{Name: "all"},
					{Name: "empty", Markets: []string{}},
					{Name: "subset", Markets: []string{"us_stock", " crypto ", "us_stock"}},
					nil,
					{Name: "one", Markets: []string{"cn_stock"}},
				},
			},
			check: func(t *testing.T, cfg *Config) {
				all := []string{"cn_stock", "crypto", "us_stock"}
				for index, want := range map[int][]string{0: all, 1: all, 2: {"us_stock", "crypto"}, 4: {"cn_stock"}} {
					if got := cfg.PolicyMarkets(cfg.Policies[index]); !reflect.DeepEqual(got, want) {
						t.Fatalf("policy %d markets = %v, want %v", index, got, want)
					}
				}
				if got := cfg.PolicyMarkets(nil); !reflect.DeepEqual(got, all) {
					t.Fatalf("nil policy markets = %v", got)
				}
				if cfg.Policies[0].Markets != nil || !reflect.DeepEqual(cfg.Policies[2].Markets, []string{"us_stock", "crypto"}) {
					t.Fatalf("stored policy markets: %v %v", cfg.Policies[0].Markets, cfg.Policies[2].Markets)
				}
				// the result is a copy: callers may edit it
				got := cfg.PolicyMarkets(cfg.Policies[2])
				got[0] = "changed"
				if cfg.Policies[2].Markets[0] != "us_stock" {
					t.Fatal("PolicyMarkets returned the policy's own slice")
				}
			},
		},
		{
			name: "account venue is optional with one trading venue",
			cfg: &Config{
				Markets: map[string]*MarketConfig{
					"crypto":   {Venue: "binance", Type: "linear"},
					"cn_stock": {Data: "tushare"},
				},
				BaseCurrency: "USDT",
				Accounts: map[string]*AccountConfig{
					"implicit": {Prod: &ApiSecretConfig{APIKey: "pk", APISecret: "ps"}, Test: &ApiSecretConfig{APIKey: "tk", APISecret: "ts"}},
					"explicit": {Venue: " binance ", Prod: &ApiSecretConfig{APIKey: "pk2", APISecret: "ps2"}},
					"paper":    {},
					"missing":  nil,
				},
			},
			check: func(t *testing.T, cfg *Config) {
				for _, name := range []string{"implicit", "explicit", "paper"} {
					account := cfg.Accounts[name]
					if account.Venue != "binance" || !account.TradesOn("binance") || account.TradesOn("tushare") {
						t.Fatalf("account %s binding: %#v", name, account)
					}
				}
				if cfg.Accounts["missing"] != nil {
					t.Fatal("nil account entry was replaced")
				}
				implicit := cfg.Accounts["implicit"]
				if got := implicit.Secret("binance", core.RunEnvProd); got != implicit.Prod || got.APISecret != "ps" {
					t.Fatalf("prod secret = %#v", got)
				}
				if got := implicit.Secret("binance", core.RunEnvTest); got != implicit.Test || got.APIKey != "tk" {
					t.Fatalf("test secret = %#v", got)
				}
			},
		},
		{
			name: "accounts on several trading venues",
			cfg: &Config{
				Markets: map[string]*MarketConfig{
					"crypto":   {Venue: "binance", Type: "linear"},
					"us_stock": {Data: "eodhd", Broker: "longbridge"},
				},
				BaseCurrency: "USD",
				Accounts: map[string]*AccountConfig{
					"coins":  {Venue: "binance", Prod: &ApiSecretConfig{APIKey: "bk", APISecret: "bs"}},
					"stocks": {Venue: "longbridge", Prod: &ApiSecretConfig{APIKey: "lk", Token: "lt"}},
					"paper":  {StakeRate: 1.5},
				},
			},
			check: func(t *testing.T, cfg *Config) {
				coins, stocks, paper := cfg.Accounts["coins"], cfg.Accounts["stocks"], cfg.Accounts["paper"]
				if coins.Venue != "binance" || stocks.Venue != "longbridge" || paper.Venue != "" {
					t.Fatalf("bindings: %q %q %q", coins.Venue, stocks.Venue, paper.Venue)
				}
				if !coins.TradesOn("binance") || coins.TradesOn("longbridge") || !stocks.TradesOn("longbridge") ||
					stocks.TradesOn("binance") || !paper.TradesOn("binance") || !paper.TradesOn("longbridge") {
					t.Fatal("TradesOn does not follow the venue binding")
				}
				if coins.Secret("longbridge", core.RunEnvProd).APIKey != "" || stocks.Secret("longbridge", core.RunEnvProd).APIKey != "lk" {
					t.Fatal("credentials crossed venues")
				}
			},
		},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			if err := test.cfg.NormalizeMarkets(); err != nil {
				t.Fatal(err)
			}
			test.check(t, test.cfg)
			// normalizing is idempotent
			before := test.cfg.Clone()
			if err := test.cfg.NormalizeMarkets(); err != nil {
				t.Fatalf("second normalization failed: %v", err)
			}
			if !reflect.DeepEqual(test.cfg.Markets, before.Markets) || test.cfg.BaseCurrency != before.BaseCurrency {
				t.Fatal("second normalization changed the markets")
			}
			test.check(t, test.cfg)
		})
	}
}

func TestNormalizeMarketsRejectsInvalidConfigs(t *testing.T) {
	binance := func() map[string]*MarketConfig { return SingleMarket("crypto", "binance", "linear") }
	twoBrokers := func() map[string]*MarketConfig {
		return map[string]*MarketConfig{
			"crypto":   {Venue: "binance", Type: "linear"},
			"us_stock": {Data: "eodhd", Broker: "longbridge"},
		}
	}
	const needMarkets = "`markets` is required: declare at least one market, e.g. `markets: {crypto: {venue: binance, type: linear}}`"
	const needBase = "`base_currency` is required: the currency stake amounts, wallets and account equity are expressed in (e.g. USD, USDT, CNY)"
	const labelRule = "a market label must match ^[a-z][a-z0-9_]*$"
	cases := []struct {
		name string
		cfg  *Config
		want string
	}{
		{"nil config", nil, "configuration is required"},
		{"no markets", &Config{BaseCurrency: "USDT"}, needMarkets},
		{"empty markets", &Config{Markets: map[string]*MarketConfig{}, BaseCurrency: "USDT"}, needMarkets},
		{"label with upper case", &Config{Markets: SingleMarket("Crypto", "binance", "linear"), BaseCurrency: "USDT"},
			"markets.Crypto: " + labelRule},
		{"label starting with a digit", &Config{Markets: SingleMarket("1crypto", "binance", "linear"), BaseCurrency: "USDT"},
			"markets.1crypto: " + labelRule},
		{"label with a dash", &Config{Markets: SingleMarket("us-stock", "binance", "linear"), BaseCurrency: "USDT"},
			"markets.us-stock: " + labelRule},
		{"empty label", &Config{Markets: SingleMarket("", "binance", "linear"), BaseCurrency: "USDT"},
			"markets.: " + labelRule},
		{"nil market entry", &Config{Markets: map[string]*MarketConfig{"crypto": nil}, BaseCurrency: "USDT"},
			"markets.crypto: a venue is required (`venue`, or `data` with an optional `broker`)"},
		{"venue with data", &Config{Markets: map[string]*MarketConfig{"crypto": {Venue: "binance", Data: "okx"}}, BaseCurrency: "USDT"},
			"markets.crypto: use either `venue` (data and broker are the same) or `data` with an optional `broker`, not both"},
		{"venue with broker", &Config{Markets: map[string]*MarketConfig{"crypto": {Venue: "binance", Broker: "okx"}}, BaseCurrency: "USDT"},
			"markets.crypto: use either `venue` (data and broker are the same) or `data` with an optional `broker`, not both"},
		{"no venue at all", &Config{Markets: map[string]*MarketConfig{"crypto": {Type: "linear"}}, BaseCurrency: "USDT"},
			"markets.crypto: a data venue is required (`venue` or `data`)"},
		{"blank venue", &Config{Markets: map[string]*MarketConfig{"crypto": {Venue: "  "}}, BaseCurrency: "USDT"},
			"markets.crypto: a data venue is required (`venue` or `data`)"},
		{"broker without data", &Config{Markets: map[string]*MarketConfig{"us_stock": {Broker: "longbridge"}}, BaseCurrency: "USD"},
			"markets.us_stock: a data venue is required (`venue` or `data`)"},
		{"unknown venue", &Config{Markets: SingleMarket("crypto", "nope", "linear"), BaseCurrency: "USDT"},
			`markets.crypto.venue: unknown venue "nope", registered venues: ` + marketsTestVenues()},
		{"venue names are case sensitive", &Config{Markets: SingleMarket("crypto", "Binance", "linear"), BaseCurrency: "USDT"},
			`markets.crypto.venue: unknown venue "Binance", registered venues: ` + marketsTestVenues()},
		{"unknown data venue", &Config{Markets: map[string]*MarketConfig{"us_stock": {Data: "nope", Broker: "longbridge"}}, BaseCurrency: "USD"},
			`markets.us_stock.data: unknown venue "nope", registered venues: ` + marketsTestVenues()},
		{"unknown broker", &Config{Markets: map[string]*MarketConfig{"us_stock": {Data: "eodhd", Broker: "nope"}}, BaseCurrency: "USD"},
			`markets.us_stock.broker: unknown venue "nope", registered trading venues: ` + marketsTestBrokers()},
		{"data venue without klines", &Config{Markets: map[string]*MarketConfig{"cn_stock": {Data: "china"}}, BaseCurrency: "CNY"},
			`markets.cn_stock.data: venue "china" cannot serve klines (it lacks the OHLCVFetcher capability), pick a data venue`},
		{"venue shorthand without klines", &Config{Markets: SingleMarket("cn_stock", "china", ""), BaseCurrency: "CNY"},
			`markets.cn_stock.venue: venue "china" cannot serve klines (it lacks the OHLCVFetcher capability), pick a data venue`},
		{"venue shorthand that cannot trade", &Config{Markets: SingleMarket("cn_stock", "tushare", ""), BaseCurrency: "CNY"},
			"markets.cn_stock.venue: venue \"tushare\" cannot trade (it lacks the OrderTrader capability); write `data: tushare` to research and backtest this market, and add a `broker` to trade it"},
		{"broker that cannot trade", &Config{Markets: map[string]*MarketConfig{"us_stock": {Data: "eodhd", Broker: "eodhd"}}, BaseCurrency: "USD"},
			`markets.us_stock.broker: venue "eodhd" cannot trade (it lacks the OrderTrader capability), registered trading venues: ` + marketsTestBrokers()},
		{"label is not a profile and profile is missing", &Config{Markets: SingleMarket("perps", "binance", "linear"), BaseCurrency: "USDT"},
			`markets.perps.profile is required: "perps" is not an embedded rule profile (` + marketsTestProfiles() + `)`},
		{"unknown profile", &Config{Markets: map[string]*MarketConfig{"crypto": {Profile: "moon", Venue: "binance"}}, BaseCurrency: "USDT"},
			`markets.crypto.profile: unknown rule profile "moon", embedded profiles: ` + marketsTestProfiles()},
		{"profiles are case sensitive", &Config{Markets: map[string]*MarketConfig{"perps": {Profile: "Crypto", Venue: "binance"}}, BaseCurrency: "USDT"},
			`markets.perps.profile: unknown rule profile "Crypto", embedded profiles: ` + marketsTestProfiles()},
		{"invalid type", &Config{Markets: SingleMarket("crypto", "binance", "swap"), BaseCurrency: "USDT"},
			`markets.crypto.type: unknown market type "swap", expected one of: ` + marketsTestTypes},
		{"invalid asset", &Config{Markets: map[string]*MarketConfig{"crypto": {Venue: "binance", Asset: []string{"crypto", "Coin"}}}, BaseCurrency: "USDT"},
			`markets.crypto.asset: unknown value "Coin", expected one of: ` + marketsTestAssets},
		{"invalid kind", &Config{Markets: map[string]*MarketConfig{"crypto": {Venue: "binance", Kind: []string{"swap"}}}, BaseCurrency: "USDT"},
			`markets.crypto.kind: unknown value "swap", expected one of: ` + marketsTestKinds},
		{"markets are checked in label order", &Config{Markets: map[string]*MarketConfig{
			"zeta": {Venue: "nope"}, "crypto": {Venue: "binance", Type: "swap"}, "alpha": {Profile: "crypto", Venue: "binance", Kind: []string{"x"}},
		}, BaseCurrency: "USDT"}, `markets.alpha.kind: unknown value "x", expected one of: ` + marketsTestKinds},
		{"unknown venue options", &Config{Markets: binance(), BaseCurrency: "USDT",
			Venues: map[string]map[string]interface{}{"okx": {}, "nope": {"proxy": "no"}}},
			"venues.nope: unknown venue, registered venues: " + marketsTestVenues()},
		{"base currency missing without quotes", &Config{Markets: binance()}, needBase},
		{"several quotes need an explicit base currency", &Config{Markets: map[string]*MarketConfig{
			"crypto": {Venue: "binance", Type: "linear", Quote: []string{"usdt", "usdc"}}}},
			"`base_currency` is required: market \"crypto\" lists several quote currencies (USDT, USDC) and the first is not taken silently; write the currency stake amounts, wallets and account equity are expressed in"},
		{"a coin-margined market needs an explicit base currency", &Config{Markets: map[string]*MarketConfig{
			"crypto": {Venue: "binance", Type: "inverse", Quote: []string{"usd"}, Settle: []string{"btc"}}}},
			"`base_currency` is required for the coin-margined market \"crypto\" (type inverse): its positions settle in the BTC coin while `quote` names the pricing currency, so write the currency stake amounts, wallets and account equity are expressed in (the settle coin, or the quote currency for a reporting view)"},
		{"base currency blank without quotes", &Config{Markets: binance(), BaseCurrency: "  "}, needBase},
		{"base currency ambiguous", &Config{Markets: map[string]*MarketConfig{
			"crypto":   {Venue: "binance", Type: "linear", Quote: []string{"USDT"}},
			"us_stock": {Data: "eodhd", Broker: "longbridge", Quote: []string{"USD"}},
		}}, needBase},
		{"policy naming an unknown market", &Config{Markets: twoBrokers(), BaseCurrency: "USD",
			Policies: []*RunPolicyConfig{{Name: "ok", Markets: []string{"crypto"}}, {Name: "bad", Markets: []string{"us_stock", "fx"}}}},
			`run_policy[1].markets: unknown market "fx", configured markets: crypto, us_stock`},
		{"policy naming a venue instead of a market", &Config{Markets: binance(), BaseCurrency: "USDT",
			Policies: []*RunPolicyConfig{{Name: "bad", Markets: []string{"binance"}}}},
			`run_policy[0].markets: unknown market "binance", configured markets: crypto`},
		{"account naming an unknown venue", &Config{Markets: binance(), BaseCurrency: "USDT",
			Accounts: map[string]*AccountConfig{"main": {Venue: "nope"}}},
			"accounts.main.venue: \"nope\" is not the broker of any market, trading venues of `markets`: binance"},
		{"account naming a registered venue no market trades on", &Config{Markets: twoBrokers(), BaseCurrency: "USD",
			Accounts: map[string]*AccountConfig{"main": {Venue: "okx"}}},
			"accounts.main.venue: \"okx\" is not the broker of any market, trading venues of `markets`: binance, longbridge"},
		{"account naming the data venue of a market", &Config{Markets: twoBrokers(), BaseCurrency: "USD",
			Accounts: map[string]*AccountConfig{"main": {Venue: "eodhd"}}},
			"accounts.main.venue: \"eodhd\" is not the broker of any market, trading venues of `markets`: binance, longbridge"},
		{"account venue when no market has a broker", &Config{Markets: map[string]*MarketConfig{"cn_stock": {Data: "tushare"}}, BaseCurrency: "CNY",
			Accounts: map[string]*AccountConfig{"main": {Venue: "tushare"}}},
			`accounts.main.venue: "tushare" is not the broker of any market (no market has a broker)`},
		{"credentials without venue on several trading venues", &Config{Markets: twoBrokers(), BaseCurrency: "USD",
			Accounts: map[string]*AccountConfig{"paper": {}, "main": {Test: &ApiSecretConfig{Password: "p"}}}},
			"accounts.main.venue is required: the markets trade on several venues (binance, longbridge)"},
		{"accounts are checked in name order", &Config{Markets: binance(), BaseCurrency: "USDT",
			Accounts: map[string]*AccountConfig{"zeta": {Venue: "z"}, "alpha": {Venue: "a"}}},
			"accounts.alpha.venue: \"a\" is not the broker of any market, trading venues of `markets`: binance"},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			for _, normalize := range []func() *errs.Error{test.cfg.NormalizeMarkets, func() *errs.Error {
				if test.cfg == nil {
					return test.cfg.NormalizeMarkets()
				}
				return test.cfg.Clone().NormalizeRuntime()
			}} {
				err := normalize()
				if err == nil {
					t.Fatalf("accepted, want %q", test.want)
				}
				if err.Code != core.ErrBadConfig {
					t.Fatalf("error code = %d, want ErrBadConfig", err.Code)
				}
				if got := err.Message(); got != test.want {
					t.Fatalf("error:\n got: %s\nwant: %s", got, test.want)
				}
			}
		})
	}
}

func TestMarketVenueErrorsListTheRegistry(t *testing.T) {
	cfg := &Config{Markets: SingleMarket("crypto", "nope", "linear"), BaseCurrency: "USDT"}
	err := cfg.NormalizeMarkets()
	if err == nil {
		t.Fatal("unknown venue accepted")
	}
	for _, venue := range []string{"binance", "okx", "tushare", "eodhd", "longbridge"} {
		if !strings.Contains(err.Message(), venue) {
			t.Fatalf("unknown venue error does not list %s: %s", venue, err.Message())
		}
	}
	cfg = &Config{Markets: map[string]*MarketConfig{"us_stock": {Data: "eodhd", Broker: "tushare"}}, BaseCurrency: "USD"}
	err = cfg.NormalizeMarkets()
	if err == nil {
		t.Fatal("a data vendor was accepted as broker")
	}
	_, listed, _ := strings.Cut(err.Message(), "registered trading venues: ")
	brokers := strings.Split(listed, ", ")
	if !slices.Contains(brokers, "longbridge") || !slices.Contains(brokers, "binance") ||
		slices.Contains(brokers, "tushare") || slices.Contains(brokers, "eodhd") {
		t.Fatalf("broker error lists the wrong venues: %s", err.Message())
	}
}

func TestMarketConfigVenueAccessors(t *testing.T) {
	cases := []struct {
		market      *MarketConfig
		data, trade string
	}{
		{nil, "", ""},
		{&MarketConfig{}, "", ""},
		{&MarketConfig{Venue: "binance"}, "binance", "binance"},
		{&MarketConfig{Data: "tushare"}, "tushare", ""},
		{&MarketConfig{Data: "eodhd", Broker: "longbridge"}, "eodhd", "longbridge"},
		{&MarketConfig{Broker: "longbridge"}, "", "longbridge"},
	}
	for _, test := range cases {
		if got := test.market.DataVenue(); got != test.data {
			t.Fatalf("DataVenue(%#v) = %q, want %q", test.market, got, test.data)
		}
		if got := test.market.TradeVenue(); got != test.trade {
			t.Fatalf("TradeVenue(%#v) = %q, want %q", test.market, got, test.trade)
		}
	}
	var nilConfig *Config
	if nilConfig.MarketLabels() != nil || nilConfig.TradeVenues() != nil || nilConfig.QuoteCurrencies() != nil ||
		nilConfig.PolicyMarkets(nil) != nil || len(nilConfig.VenueOptions("binance", nil)) != 0 {
		t.Fatal("market helpers of a nil config are not empty")
	}
}

func TestVenueOptionsOverlayMarketOptions(t *testing.T) {
	cfg := &Config{
		Venues: map[string]map[string]interface{}{
			"binance": {
				"proxy": "http://127.0.0.1:7890", "timeout": 30,
				"fees": map[string]interface{}{"linear": map[string]interface{}{"taker": 0.0005}},
			},
			"okx": {"proxy": "no"},
		},
	}
	market := &MarketConfig{Venue: "binance", Options: map[string]interface{}{
		"proxy": "no", "market_snapshot": "@x.json",
		"hosts": []interface{}{"a", "b"},
	}}

	got := cfg.VenueOptions("binance", market)
	want := map[string]interface{}{
		"proxy": "no", "timeout": 30, "market_snapshot": "@x.json", "hosts": []interface{}{"a", "b"},
		"fees": map[string]interface{}{"linear": map[string]interface{}{"taker": 0.0005}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("overlaid options:\n got: %#v\nwant: %#v", got, want)
	}
	// a fresh, deep copy: adapters may edit their options
	got["proxy"] = "changed"
	got["extra"] = true
	got["fees"].(map[string]interface{})["linear"].(map[string]interface{})["taker"] = 1.0
	got["hosts"].([]interface{})[0] = "z"
	if cfg.Venues["binance"]["proxy"] != "http://127.0.0.1:7890" || len(cfg.Venues["binance"]) != 3 ||
		cfg.Venues["binance"]["fees"].(map[string]interface{})["linear"].(map[string]interface{})["taker"] != 0.0005 ||
		market.Options["proxy"] != "no" || market.Options["hosts"].([]interface{})[0] != "a" || len(market.Options) != 3 {
		t.Fatal("VenueOptions shares state with the configuration")
	}

	if only := cfg.VenueOptions("binance", nil); len(only) != 3 || only["proxy"] != "http://127.0.0.1:7890" || only["timeout"] != 30 {
		t.Fatalf("venue options without a market: %#v", only)
	}
	if other := cfg.VenueOptions("okx", market); other["proxy"] != "no" || other["market_snapshot"] != "@x.json" || len(other) != 3 {
		t.Fatalf("options of another venue: %#v", other)
	}
	if none := cfg.VenueOptions("kraken", nil); none == nil || len(none) != 0 {
		t.Fatalf("options of a venue without settings: %#v", none)
	}
	if bare := (&Config{}).VenueOptions("binance", market); !reflect.DeepEqual(bare, market.Options) {
		t.Fatalf("market options without venue settings: %#v", bare)
	}
}

func TestAccountSecretAndTradesOn(t *testing.T) {
	prod := &ApiSecretConfig{APIKey: "pk", APISecret: "ps", Password: "pp"}
	test := &ApiSecretConfig{APIKey: "tk", APISecret: "ts"}
	bound := &AccountConfig{Venue: "binance", Prod: prod, Test: test}
	unbound := &AccountConfig{Prod: prod, Test: test}
	prodOnly := &AccountConfig{Venue: "binance", Prod: prod}
	var missing *AccountConfig
	empty := ApiSecretConfig{}
	cases := []struct {
		name       string
		account    *AccountConfig
		venue, env string
		want       *ApiSecretConfig
	}{
		{"bound prod", bound, "binance", core.RunEnvProd, prod},
		{"bound test", bound, "binance", core.RunEnvTest, test},
		{"dry run uses prod credentials", bound, "binance", core.RunEnvDryRun, prod},
		{"empty env uses prod credentials", bound, "binance", "", prod},
		{"bound account on another venue", bound, "okx", core.RunEnvProd, nil},
		{"bound account on another venue in test", bound, "okx", core.RunEnvTest, nil},
		{"bound account without a venue filter", bound, "", core.RunEnvProd, prod},
		{"unbound account on any venue", unbound, "okx", core.RunEnvProd, prod},
		{"unbound account in test", unbound, "longbridge", core.RunEnvTest, test},
		{"missing test credentials do not fall back to prod", prodOnly, "binance", core.RunEnvTest, nil},
		{"account without credentials", &AccountConfig{Venue: "binance"}, "binance", core.RunEnvProd, nil},
		{"nil account", missing, "binance", core.RunEnvProd, nil},
	}
	for _, c := range cases {
		got := c.account.Secret(c.venue, c.env)
		if got == nil {
			t.Fatalf("%s: Secret returned nil", c.name)
		}
		if c.want == nil {
			if !reflect.DeepEqual(*got, empty) || got == prod || got == test {
				t.Fatalf("%s: credentials leaked: %#v", c.name, got)
			}
			continue
		}
		if got != c.want {
			t.Fatalf("%s: secret = %#v, want %#v", c.name, got, c.want)
		}
	}

	if !bound.TradesOn("binance") || bound.TradesOn("okx") || bound.TradesOn("") {
		t.Fatal("a bound account trades only on its venue")
	}
	if !unbound.TradesOn("binance") || !unbound.TradesOn("okx") {
		t.Fatal("an unbound account trades on every venue")
	}
	if missing.TradesOn("binance") || missing.HasCredentials() {
		t.Fatal("a nil account trades or has credentials")
	}
	for name, item := range map[string]struct {
		account *AccountConfig
		want    bool
	}{
		"empty":         {&AccountConfig{}, false},
		"empty secrets": {&AccountConfig{Prod: &ApiSecretConfig{}, Test: &ApiSecretConfig{}}, false},
		"prod key":      {&AccountConfig{Prod: &ApiSecretConfig{APIKey: "k"}}, true},
		"prod secret":   {&AccountConfig{Prod: &ApiSecretConfig{APISecret: "s"}}, true},
		"test password": {&AccountConfig{Test: &ApiSecretConfig{Password: "p"}}, true},
		"venue only":    {&AccountConfig{Venue: "binance"}, false},
	} {
		if got := item.account.HasCredentials(); got != item.want {
			t.Fatalf("HasCredentials(%s) = %v, want %v", name, got, item.want)
		}
	}
}

func TestMarketsYAMLLoadsScalarAndListForms(t *testing.T) {
	snapshot, err := loadMarketsYAML(t, `
env: dry_run
markets:
  crypto:
    venue: binance
    type: linear
    asset: crypto
    kind: perp
    quote: usdt
    settle: USDT
    options: {proxy: "no", fees: {linear: {taker: 0.0004}}}
  us_stock:
    data: eodhd
    broker: longbridge
    asset: [stock, etf]
    kind: [spot]
    quote: [USD]
  cn_stock: {data: tushare}
  growth: {profile: us_stock, data: eodhd}
venues:
  binance: {proxy: http://127.0.0.1:7890, timeout: 30}
  longbridge: {region: hk}
base_currency: usd
accounts:
  coins: {venue: binance, prod: {api_key: bk, api_secret: bs}, test: {api_key: btk, api_secret: bts}}
  stocks: {venue: longbridge, prod: {api_key: lk, api_secret: ls, password: lp, token: lt}}
  paper: {}
run_policy:
  - name: everywhere
  - name: scalar
    markets: crypto
  - name: listed
    markets: [us_stock, crypto]
`)
	if err != nil {
		t.Fatal(err)
	}
	cfg := snapshot.View()
	wantMarkets := map[string]*MarketConfig{
		"crypto": {
			Profile: "crypto", Venue: "binance", Type: "linear",
			Asset: []string{"crypto"}, Kind: []string{"perp"}, Quote: []string{"USDT"}, Settle: []string{"USDT"},
			Options: map[string]interface{}{"proxy": "no", "fees": map[string]interface{}{"linear": map[string]interface{}{"taker": 0.0004}}},
		},
		"us_stock": {
			Profile: "us_stock", Data: "eodhd", Broker: "longbridge",
			Asset: []string{"stock", "etf"}, Kind: []string{"spot"}, Quote: []string{"USD"},
		},
		"cn_stock": {Profile: "cn_stock", Data: "tushare"},
		"growth":   {Profile: "us_stock", Data: "eodhd"},
	}
	if !reflect.DeepEqual(cfg.Markets, wantMarkets) {
		for label, want := range wantMarkets {
			if !reflect.DeepEqual(cfg.Markets[label], want) {
				t.Errorf("markets.%s:\n got: %#v\nwant: %#v", label, cfg.Markets[label], want)
			}
		}
		t.Fatalf("markets = %v", cfg.MarketLabels())
	}
	if cfg.BaseCurrency != "USD" || !reflect.DeepEqual(cfg.QuoteCurrencies(), []string{"USD", "USDT"}) {
		t.Fatalf("base %q quotes %v", cfg.BaseCurrency, cfg.QuoteCurrencies())
	}
	if !reflect.DeepEqual(cfg.TradeVenues(), []string{"binance", "longbridge"}) {
		t.Fatalf("trade venues = %v", cfg.TradeVenues())
	}
	wantOptions := map[string]interface{}{
		"proxy": "no", "timeout": 30, "fees": map[string]interface{}{"linear": map[string]interface{}{"taker": 0.0004}},
	}
	if got := cfg.VenueOptions("binance", cfg.Markets["crypto"]); !reflect.DeepEqual(got, wantOptions) {
		t.Fatalf("binance options:\n got: %#v\nwant: %#v", got, wantOptions)
	}
	if got := cfg.VenueOptions("longbridge", cfg.Markets["us_stock"]); !reflect.DeepEqual(got, map[string]interface{}{"region": "hk"}) {
		t.Fatalf("longbridge options: %#v", got)
	}
	all := []string{"cn_stock", "crypto", "growth", "us_stock"}
	for index, want := range [][]string{all, {"crypto"}, {"us_stock", "crypto"}} {
		if got := cfg.PolicyMarkets(cfg.Policies[index]); !reflect.DeepEqual(got, want) {
			t.Fatalf("policy %s markets = %v, want %v", cfg.Policies[index].Name, got, want)
		}
		if len(cfg.Policies[index].More) != 0 {
			t.Fatalf("policy %s leaked `markets` into its open parameters: %v", cfg.Policies[index].Name, cfg.Policies[index].More)
		}
	}
	coins, stocks, paper := cfg.Accounts["coins"], cfg.Accounts["stocks"], cfg.Accounts["paper"]
	if coins.Venue != "binance" || stocks.Venue != "longbridge" || paper.Venue != "" {
		t.Fatalf("account venues: %q %q %q", coins.Venue, stocks.Venue, paper.Venue)
	}
	if got := coins.Secret("binance", core.RunEnvProd); got.APIKey != "bk" || got.APISecret != "bs" {
		t.Fatalf("coins prod secret: %#v", got)
	}
	if got := coins.Secret("binance", core.RunEnvTest); got.APIKey != "btk" || got.APISecret != "bts" {
		t.Fatalf("coins test secret: %#v", got)
	}
	if got := stocks.Secret("longbridge", core.RunEnvProd); got.APIKey != "lk" || got.Password != "lp" {
		t.Fatalf("stocks prod secret: %#v", got)
	}
	if coins.Secret("longbridge", core.RunEnvProd).APIKey != "" || stocks.Secret("longbridge", core.RunEnvTest).APIKey != "" {
		t.Fatal("credentials crossed venues or environments")
	}
	if !coins.TradesOn("binance") || coins.TradesOn("longbridge") || !paper.TradesOn("binance") || !paper.TradesOn("longbridge") {
		t.Fatal("TradesOn does not follow the loaded binding")
	}

	// the dumped configuration is itself a loadable configuration with the same markets
	dumped, err := cfg.DumpYaml()
	if err != nil {
		t.Fatal(err)
	}
	again, err := ParseYmlConfig(dumped, "dumped.yml")
	if err != nil {
		t.Fatalf("dumped configuration does not load: %v\n%s", err, dumped)
	}
	if err := again.NormalizeMarkets(); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(again.Markets, cfg.Markets) || !reflect.DeepEqual(again.Venues, cfg.Venues) ||
		again.BaseCurrency != cfg.BaseCurrency || !reflect.DeepEqual(again.Policies[2].Markets, []string{"us_stock", "crypto"}) ||
		again.Accounts["coins"].Venue != "binance" || again.Accounts["coins"].Test.APISecret != "bts" {
		t.Fatalf("dump round trip changed the markets:\n%s", dumped)
	}
}

func TestMarketsYAMLDefaultsFromSingleMarket(t *testing.T) {
	snapshot, err := loadMarketsYAML(t, `
markets:
  crypto: {venue: binance, type: linear, quote: USDT}
accounts:
  main: {prod: {api_key: k, api_secret: s}}
run_policy:
  - name: demo
`)
	if err != nil {
		t.Fatal(err)
	}
	cfg := snapshot.View()
	if cfg.BaseCurrency != "USDT" || cfg.Markets["crypto"].Profile != "crypto" || cfg.Accounts["main"].Venue != "binance" ||
		cfg.Env != core.RunEnvDryRun || !reflect.DeepEqual(cfg.PolicyMarkets(cfg.Policies[0]), []string{"crypto"}) {
		t.Fatalf("single-market defaults: base %q market %#v account %#v", cfg.BaseCurrency, cfg.Markets["crypto"], cfg.Accounts["main"])
	}
	if got := cfg.Accounts["main"].Secret("binance", cfg.Env).APIKey; got != "k" {
		t.Fatalf("dry-run secret = %q", got)
	}
}

func TestMarketsYAMLLayersMergeByLabel(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "base.yml")
	overlay := filepath.Join(dir, "overlay.yml")
	if err := os.WriteFile(base, []byte("time_start: '20240101'\ntime_end: '20240201'\nmarkets:\n  crypto: {venue: binance, type: linear, quote: USDT}\nvenues:\n  binance: {proxy: 'no', timeout: 30}\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(overlay, []byte("markets:\n  crypto: {type: spot}\n  us_stock: {data: eodhd, broker: longbridge, quote: USD}\nvenues:\n  binance: {timeout: 5}\nbase_currency: USD\n"), 0600); err != nil {
		t.Fatal(err)
	}
	snapshot, err := LoadRuntimeSpec(&LoadOptions{DataDir: dir, NoDefault: true, Configs: ArrString{base, overlay}})
	if err != nil {
		t.Fatal(err)
	}
	cfg := snapshot.View()
	crypto := cfg.Markets["crypto"]
	if crypto == nil || crypto.Venue != "binance" || crypto.Type != "spot" || !reflect.DeepEqual(crypto.Quote, []string{"USDT"}) {
		t.Fatalf("overlay did not merge the market by label: %#v", crypto)
	}
	if cfg.Markets["us_stock"] == nil || cfg.Markets["us_stock"].TradeVenue() != "longbridge" || cfg.BaseCurrency != "USD" {
		t.Fatalf("overlay market missing: %v", cfg.MarketLabels())
	}
	if cfg.Venues["binance"]["proxy"] != "no" || cfg.Venues["binance"]["timeout"] != 5 {
		t.Fatalf("venue options were not merged: %#v", cfg.Venues["binance"])
	}
}

func TestMarketsYAMLRejectsInvalidDocuments(t *testing.T) {
	const crypto = "markets: {crypto: {venue: binance, type: linear}}\n"
	nested := func(account, venue string) string {
		return "accounts." + account + "." + venue + ": credentials are no longer nested under the venue name; write `venue: " + venue + "` with `prod`/`test` beside it"
	}
	cases := []struct {
		name string
		body string
		want string
	}{
		{"removed exchange", crypto + "base_currency: USDT\nexchange: {name: binance, binance: {proxy: 'no'}}\n",
			"`exchange` is no longer a configuration key: declare venues under `markets` (e.g. `markets: {crypto: {venue: binance, type: linear}}`) and their options under `venues.<id>`"},
		{"removed market_type", crypto + "base_currency: USDT\nmarket_type: linear\n",
			"`market_type` is no longer a configuration key: set `type` on the market entry under `markets`"},
		{"removed contract_type", crypto + "base_currency: USDT\ncontract_type: swap\n",
			"`contract_type` is no longer a configuration key: set `kind` (perp / future / option) on the market entry under `markets`"},
		{"removed extra_markets", crypto + "base_currency: USDT\nextra_markets: [{exchange: okx, market_type: spot}]\n",
			"`extra_markets` is no longer a configuration key: declare one entry per market under `markets`"},
		{"removed stake_currency", crypto + "base_currency: USDT\nstake_currency: [USDT]\n",
			"`stake_currency` is no longer a configuration key: set `base_currency`, and `quote` on the market entry under `markets`"},
		{"removed key with a null value", crypto + "base_currency: USDT\nexchange:\n",
			"`exchange` is no longer a configuration key: declare venues under `markets`"},
		{"several removed keys report the first by name", "stake_currency: [USDT]\nmarket_type: linear\nexchange: {name: binance}\n",
			"`exchange` is no longer a configuration key: "},
		{"nested prod credentials", crypto + "base_currency: USDT\naccounts: {main: {binance: {prod: {api_key: k, api_secret: s}}}}\n",
			nested("main", "binance")},
		{"nested test credentials", crypto + "base_currency: USDT\naccounts: {sub: {leverage: 3, okx: {test: {api_key: k, api_secret: s}}}}\n",
			nested("sub", "okx")},
		{"markets is not a mapping", "markets: [binance]\nbase_currency: USDT\n", "markets must be a mapping of label to market"},
		{"market entry is not a mapping", "markets: {crypto: binance}\nbase_currency: USDT\n", "markets.crypto must be a mapping"},
		{"no markets", "base_currency: USDT\n",
			"`markets` is required: declare at least one market, e.g. `markets: {crypto: {venue: binance, type: linear}}`"},
		{"null market entry", "markets: {crypto: }\nbase_currency: USDT\n",
			"markets.crypto: a venue is required (`venue`, or `data` with an optional `broker`)"},
		{"bad label", "markets: {US-Stock: {data: eodhd}}\nbase_currency: USD\n",
			"markets.US-Stock: a market label must match ^[a-z][a-z0-9_]*$"},
		{"venue and data", "markets: {crypto: {venue: binance, data: okx}}\nbase_currency: USDT\n",
			"markets.crypto: use either `venue` (data and broker are the same) or `data` with an optional `broker`, not both"},
		{"unknown venue", "markets: {crypto: {venue: nope}}\nbase_currency: USDT\n",
			`markets.crypto.venue: unknown venue "nope", registered venues: ` + marketsTestVenues()},
		{"data venue without klines", "markets: {cn_stock: {data: china}}\nbase_currency: CNY\n",
			`markets.cn_stock.data: venue "china" cannot serve klines (it lacks the OHLCVFetcher capability), pick a data venue`},
		{"broker that cannot trade", "markets: {us_stock: {data: eodhd, broker: tushare}}\nbase_currency: USD\n",
			`markets.us_stock.broker: venue "tushare" cannot trade (it lacks the OrderTrader capability), registered trading venues: ` + marketsTestBrokers()},
		{"profile missing", "markets: {perps: {venue: binance}}\nbase_currency: USDT\n",
			`markets.perps.profile is required: "perps" is not an embedded rule profile (` + marketsTestProfiles() + `)`},
		{"unknown profile", "markets: {perps: {venue: binance, profile: moon}}\nbase_currency: USDT\n",
			`markets.perps.profile: unknown rule profile "moon", embedded profiles: ` + marketsTestProfiles()},
		{"invalid type", "markets: {crypto: {venue: binance, type: swap}}\nbase_currency: USDT\n",
			`markets.crypto.type: unknown market type "swap", expected one of: ` + marketsTestTypes},
		{"invalid scalar asset", "markets: {crypto: {venue: binance, asset: coin}}\nbase_currency: USDT\n",
			`markets.crypto.asset: unknown value "coin", expected one of: ` + marketsTestAssets},
		{"invalid kind in a list", "markets: {crypto: {venue: binance, kind: [perp, swap]}}\nbase_currency: USDT\n",
			`markets.crypto.kind: unknown value "swap", expected one of: ` + marketsTestKinds},
		{"base currency missing", crypto,
			"`base_currency` is required: the currency stake amounts, wallets and account equity are expressed in (e.g. USD, USDT, CNY)"},
		{"base currency ambiguous", "markets:\n  crypto: {venue: binance, quote: USDT}\n  us_stock: {data: eodhd, quote: USD}\n",
			"`base_currency` is required: the currency stake amounts, wallets and account equity are expressed in (e.g. USD, USDT, CNY)"},
		{"scalar policy market unknown", crypto + "base_currency: USDT\nrun_policy: [{name: demo, markets: us_stock}]\n",
			`run_policy[0].markets: unknown market "us_stock", configured markets: crypto`},
		{"listed policy market unknown", crypto + "base_currency: USDT\nrun_policy: [{name: ok}, {name: demo, markets: [crypto, fx]}]\n",
			`run_policy[1].markets: unknown market "fx", configured markets: crypto`},
		{"account on a venue without market", crypto + "base_currency: USDT\naccounts: {main: {venue: okx, prod: {api_key: k, api_secret: s}}}\n",
			"accounts.main.venue: \"okx\" is not the broker of any market, trading venues of `markets`: binance"},
		{"account on a data-only venue", "markets: {cn_stock: {data: tushare}}\nbase_currency: CNY\naccounts: {main: {venue: tushare}}\n",
			`accounts.main.venue: "tushare" is not the broker of any market (no market has a broker)`},
		{"credentials without venue on several brokers",
			"markets:\n  crypto: {venue: binance}\n  us_stock: {data: eodhd, broker: longbridge}\nbase_currency: USD\naccounts: {main: {prod: {api_key: k, api_secret: s}}}\n",
			"accounts.main.venue is required: the markets trade on several venues (binance, longbridge)"},
		{"unknown venue options", crypto + "base_currency: USDT\nvenues: {nope: {proxy: 'no'}}\n",
			"venues.nope: unknown venue, registered venues: " + marketsTestVenues()},
	}
	for _, test := range cases {
		t.Run(test.name, func(t *testing.T) {
			snapshot, err := loadMarketsYAML(t, test.body)
			if err == nil {
				t.Fatalf("accepted: %#v", snapshot.View().Markets)
			}
			if err.Code != core.ErrBadConfig {
				t.Fatalf("error code = %d, want ErrBadConfig: %v", err.Code, err)
			}
			if !strings.Contains(err.Short(), test.want) {
				t.Fatalf("error:\n got: %s\nwant: %s", err.Short(), test.want)
			}
		})
	}
}

// The removed-key and credential-shape checks run per layer, before any merge, with their exact text.
func TestNormalizeMarketLayerMessages(t *testing.T) {
	for key, hint := range map[string]string{
		"exchange":        "declare venues under `markets` (e.g. `markets: {crypto: {venue: binance, type: linear}}`) and their options under `venues.<id>`",
		"market_type":     "set `type` on the market entry under `markets`",
		"contract_type":   "set `kind` (perp / future / option) on the market entry under `markets`",
		"extra_markets":   "declare one entry per market under `markets`",
		"stake_currency":  "set `base_currency`, and `quote` on the market entry under `markets`",
		"low_cost_action": "remove it, the minimum order size comes from the instrument rule set",
	} {
		err := normalizeMarketLayer(map[string]any{"name": "bot", key: "value"})
		want := "`" + key + "` is no longer a configuration key: " + hint
		if err == nil || err.Error() != want {
			t.Fatalf("removed key %s:\n got: %v\nwant: %s", key, err, want)
		}
	}
	if len(removedRootKeys) != 6 {
		t.Fatalf("removed root keys changed: %v", removedRootKeys)
	}
	// deterministic when a layer carries several removed keys
	for i := 0; i < 50; i++ {
		err := normalizeMarketLayer(map[string]any{"stake_currency": []any{"USDT"}, "market_type": "linear", "extra_markets": nil})
		if err == nil || !strings.HasPrefix(err.Error(), "`extra_markets` is no longer a configuration key: ") {
			t.Fatalf("removed-key report is not stable: %v", err)
		}
	}

	layer := map[string]any{
		"markets": map[string]any{
			"crypto":   map[string]any{"venue": "binance", "asset": "crypto", "kind": "perp", "quote": "USDT", "settle": "USDT", "type": "linear"},
			"us_stock": map[string]any{"data": "eodhd", "quote": []any{"USD"}},
			"cn_stock": nil,
		},
		"accounts": map[string]any{
			"main":  map[string]any{"venue": "binance", "prod": map[string]any{"api_key": "k"}, "test": map[string]any{"api_key": "t"}, "api_server": map[string]any{"pwd": "x"}},
			"empty": nil,
		},
		"run_policy": []any{map[string]any{"name": "a", "markets": "crypto"}, map[string]any{"name": "b", "markets": []any{"us_stock"}}, "junk"},
	}
	if err := normalizeMarketLayer(layer); err != nil {
		t.Fatal(err)
	}
	crypto := layer["markets"].(map[string]any)["crypto"].(map[string]any)
	for _, key := range []string{"asset", "kind", "quote", "settle"} {
		if list, ok := crypto[key].([]any); !ok || len(list) != 1 {
			t.Fatalf("scalar %s was not lifted to a list: %#v", key, crypto[key])
		}
	}
	if crypto["type"] != "linear" || crypto["venue"] != "binance" {
		t.Fatalf("scalar-only fields were lifted: %#v", crypto)
	}
	policies := layer["run_policy"].([]any)
	if !reflect.DeepEqual(policies[0].(map[string]any)["markets"], []any{"crypto"}) ||
		!reflect.DeepEqual(policies[1].(map[string]any)["markets"], []any{"us_stock"}) {
		t.Fatalf("policy markets: %#v", policies)
	}

	for name, account := range map[string]map[string]any{
		"prod": {"binance": map[string]any{"prod": map[string]any{"api_key": "k"}}},
		"test": {"binance": map[string]any{"test": map[string]any{"api_key": "k"}}},
	} {
		err := normalizeMarketLayer(map[string]any{"accounts": map[string]any{"main": account}})
		want := "accounts.main.binance: credentials are no longer nested under the venue name; write `venue: binance` with `prod`/`test` beside it"
		if err == nil || err.Error() != want {
			t.Fatalf("nested %s credentials:\n got: %v\nwant: %s", name, err, want)
		}
	}
	for name, markets := range map[string]any{"list": []any{"binance"}, "scalar": "binance"} {
		if err := normalizeMarketLayer(map[string]any{"markets": markets}); err == nil || err.Error() != "markets must be a mapping of label to market" {
			t.Fatalf("markets as %s: %v", name, err)
		}
	}
	if err := normalizeMarketLayer(map[string]any{"markets": map[string]any{"crypto": []any{"binance"}}}); err == nil ||
		err.Error() != "markets.crypto must be a mapping" {
		t.Fatalf("market entry as list: %v", err)
	}
	if err := normalizeMarketLayer(map[string]any{"markets": nil}); err != nil {
		t.Fatalf("null markets in a layer: %v", err)
	}
}

func TestConfigCloneDeepCopiesMarketsAndVenues(t *testing.T) {
	source := &Config{
		Markets: map[string]*MarketConfig{
			"crypto": {
				Profile: "crypto", Venue: "binance", Type: "linear",
				Asset: []string{"crypto"}, Kind: []string{"perp"}, Quote: []string{"USDT"}, Settle: []string{"USDT"},
				Options: map[string]interface{}{"fees": map[string]interface{}{"taker": 0.0004}, "hosts": []interface{}{"a"}},
			},
			"us_stock": {Profile: "us_stock", Data: "eodhd", Broker: "longbridge"},
			"empty":    nil,
		},
		Venues: map[string]map[string]interface{}{
			"binance":    {"proxy": "no", "fees": map[string]interface{}{"maker": 0.0002}},
			"longbridge": nil,
		},
		BaseCurrency: "USD",
		Policies:     []*RunPolicyConfig{{Name: "demo", Markets: []string{"crypto", "us_stock"}}},
	}
	for name, clone := range map[string]*Config{"Clone": source.Clone(), "Snapshot": NewSpec(source).View()} {
		if !reflect.DeepEqual(clone.Markets, source.Markets) || !reflect.DeepEqual(clone.Venues, source.Venues) ||
			clone.BaseCurrency != "USD" {
			t.Fatalf("%s lost market fields:\n got: %#v %#v\nwant: %#v %#v", name, clone.Markets, clone.Venues, source.Markets, source.Venues)
		}
		if clone.Markets["crypto"] == source.Markets["crypto"] || clone.Markets["us_stock"] == source.Markets["us_stock"] {
			t.Fatalf("%s shares market entries", name)
		}
		if market, exists := clone.Markets["empty"]; !exists || market != nil {
			t.Fatalf("%s changed a nil market entry: %#v", name, market)
		}
		market := clone.Markets["crypto"]
		market.Venue, market.Type, market.Profile = "okx", "spot", "changed"
		market.Asset[0], market.Kind[0], market.Quote[0], market.Settle[0] = "stock", "spot", "USDC", "USDC"
		market.Options["fees"].(map[string]interface{})["taker"] = 1.0
		market.Options["hosts"].([]interface{})[0] = "z"
		market.Options["added"] = true
		clone.Markets["added"] = &MarketConfig{Venue: "okx"}
		delete(clone.Markets, "us_stock")
		clone.Venues["binance"]["proxy"] = "changed"
		clone.Venues["binance"]["fees"].(map[string]interface{})["maker"] = 1.0
		clone.Venues["okx"] = map[string]interface{}{"proxy": "no"}
		delete(clone.Venues, "longbridge")
		clone.BaseCurrency = "CNY"

		want := &MarketConfig{
			Profile: "crypto", Venue: "binance", Type: "linear",
			Asset: []string{"crypto"}, Kind: []string{"perp"}, Quote: []string{"USDT"}, Settle: []string{"USDT"},
			Options: map[string]interface{}{"fees": map[string]interface{}{"taker": 0.0004}, "hosts": []interface{}{"a"}},
		}
		if !reflect.DeepEqual(source.Markets["crypto"], want) || len(source.Markets) != 3 || source.Markets["us_stock"] == nil {
			t.Fatalf("%s shares market state with its source: %#v", name, source.Markets["crypto"])
		}
		if !reflect.DeepEqual(source.Venues["binance"], map[string]interface{}{"proxy": "no", "fees": map[string]interface{}{"maker": 0.0002}}) ||
			len(source.Venues) != 2 || source.BaseCurrency != "USD" {
			t.Fatalf("%s shares venue state with its source: %#v", name, source.Venues)
		}
	}
	// the snapshot also owns the policy market lists
	view := NewSpec(source).View()
	view.Policies[0].Markets[0] = "changed"
	if source.Policies[0].Markets[0] != "crypto" {
		t.Fatal("snapshot shares policy markets with its source")
	}
	policy := source.Policies[0].Clone()
	policy.Markets[1] = "changed"
	if source.Policies[0].Markets[1] != "us_stock" {
		t.Fatal("policy clone shares its markets")
	}

	var missing *MarketConfig
	if missing.Clone() != nil {
		t.Fatal("clone of a nil market is not nil")
	}
	if empty := (&Config{}).Clone(); empty.Markets != nil || empty.Venues != nil {
		t.Fatalf("clone of an empty config invented markets: %#v %#v", empty.Markets, empty.Venues)
	}
	bare := (&MarketConfig{Data: "tushare"}).Clone()
	if !reflect.DeepEqual(bare, &MarketConfig{Data: "tushare"}) {
		t.Fatalf("clone of a bare market: %#v", bare)
	}
}

func TestDesensitizeStripsCredentialsAndVenueOptions(t *testing.T) {
	source := &Config{
		Markets: map[string]*MarketConfig{
			"crypto": {
				Profile: "crypto", Venue: "binance", Type: "linear", Quote: []string{"USDT"}, Kind: []string{"perp"},
				Options: map[string]interface{}{"api_token": "market-token", "proxy": "http://u:market-proxy-pass@h:1"},
			},
			"us_stock": {Profile: "us_stock", Data: "eodhd", Broker: "longbridge", Options: map[string]interface{}{"token": "data-token"}},
			"cn_stock": {Profile: "cn_stock", Data: "tushare"},
		},
		Venues: map[string]map[string]interface{}{
			"eodhd":   {"api_token": "venue-token"},
			"binance": {"proxy": "http://u:venue-proxy-pass@h:1", "fees": map[string]interface{}{"taker": 0.0005}},
		},
		BaseCurrency: "USD",
		Accounts: map[string]*AccountConfig{
			"coins": {
				Venue: "binance", Leverage: 3, NoTrade: true,
				Prod:      &ApiSecretConfig{APIKey: "prod-key", APISecret: "prod-secret", Password: "prod-pass"},
				Test:      &ApiSecretConfig{APIKey: "test-key", APISecret: "test-secret", Password: "test-pass"},
				APIServer: &AccPwdRole{Pwd: "dash-pass", PasswordHash: "dash-hash", Role: "admin"},
			},
			"stocks": {Venue: "longbridge", Prod: &ApiSecretConfig{APIKey: "lb-key", APISecret: "lb-secret"}},
			"paper":  {},
		},
		Policies: []*RunPolicyConfig{{Name: "demo", Markets: []string{"crypto"}}},
	}
	safe := source.Desensitize()

	if safe.Venues != nil {
		t.Fatalf("venue options survived: %#v", safe.Venues)
	}
	wantMarkets := map[string]*MarketConfig{
		"crypto":   {Profile: "crypto", Venue: "binance", Type: "linear", Quote: []string{"USDT"}, Kind: []string{"perp"}},
		"us_stock": {Profile: "us_stock", Data: "eodhd", Broker: "longbridge"},
		"cn_stock": {Profile: "cn_stock", Data: "tushare"},
	}
	if !reflect.DeepEqual(safe.Markets, wantMarkets) {
		t.Fatalf("desensitized markets:\n got: %#v\nwant: %#v", safe.Markets, wantMarkets)
	}
	for name, account := range safe.Accounts {
		if account.Prod != nil || account.Test != nil || account.APIServer != nil || account.HasCredentials() {
			t.Fatalf("account %s kept credentials: %#v", name, account)
		}
	}
	if coins := safe.Accounts["coins"]; coins.Venue != "binance" || coins.Leverage != 3 || !coins.NoTrade ||
		safe.Accounts["stocks"].Venue != "longbridge" || len(safe.Accounts) != 3 {
		t.Fatalf("non-sensitive account fields were dropped: %#v", safe.Accounts)
	}
	if safe.BaseCurrency != "USD" || !reflect.DeepEqual(safe.Policies[0].Markets, []string{"crypto"}) {
		t.Fatal("non-sensitive market settings were dropped")
	}
	dumped, err := safe.DumpYaml()
	if err != nil {
		t.Fatal(err)
	}
	for _, secret := range []string{
		"market-token", "market-proxy-pass", "data-token", "venue-token", "venue-proxy-pass",
		"prod-key", "prod-secret", "prod-pass", "test-key", "test-secret", "test-pass", "dash-pass", "dash-hash",
		"lb-key", "lb-secret", "venues:", "options:", "api_key", "api_secret",
	} {
		if strings.Contains(string(dumped), secret) {
			t.Fatalf("desensitized YAML contains %q:\n%s", secret, dumped)
		}
	}
	for _, kept := range []string{"markets:", "venue: binance", "broker: longbridge", "data: tushare", "base_currency: USD"} {
		if !strings.Contains(string(dumped), kept) {
			t.Fatalf("desensitized YAML lost %q:\n%s", kept, dumped)
		}
	}

	// the source keeps everything and shares nothing with the desensitized copy
	safe.Markets["crypto"].Quote[0] = "USDC"
	safe.Markets["crypto"].Venue = "okx"
	safe.Accounts["coins"].Venue = "okx"
	delete(safe.Markets, "cn_stock")
	coins := source.Accounts["coins"]
	if coins.Venue != "binance" || coins.Secret("binance", core.RunEnvProd).APISecret != "prod-secret" ||
		coins.Secret("binance", core.RunEnvTest).Password != "test-pass" || coins.APIServer.Pwd != "dash-pass" ||
		source.Accounts["stocks"].Prod.APIKey != "lb-key" {
		t.Fatal("desensitizing mutated the source credentials")
	}
	if source.Venues["eodhd"]["api_token"] != "venue-token" || len(source.Venues) != 2 ||
		source.Markets["crypto"].Options["api_token"] != "market-token" || source.Markets["us_stock"].Options["token"] != "data-token" ||
		source.Markets["crypto"].Quote[0] != "USDT" || source.Markets["crypto"].Venue != "binance" || len(source.Markets) != 3 {
		t.Fatal("desensitizing mutated the source venue or market options")
	}
}

// TestBaseCurrencyAmbiguousIsTyped: a market with several quotes, or a coin-margined market, without an explicit
// base_currency is the typed base_currency_ambiguous issue on the field base_currency, and writing it fixes it.
func TestBaseCurrencyAmbiguousIsTyped(t *testing.T) {
	for name, market := range map[string]*MarketConfig{
		"several quotes": {Venue: "binance", Type: "linear", Quote: []string{"USDT", "USDC"}},
		"coin margined":  {Venue: "binance", Type: "inverse", Quote: []string{"USD"}, Settle: []string{"BTC"}},
	} {
		cfg := &Config{Markets: map[string]*MarketConfig{"crypto": market}}
		err := cfg.NormalizeMarkets()
		if err == nil {
			t.Fatalf("%s: accepted", name)
		}
		issues := IssuesOf(err)
		if len(issues) != 1 || issues[0].Code != CodeBaseCurrencyAmbiguous || issues[0].Field != "base_currency" {
			t.Fatalf("%s: issues = %+v", name, issues)
		}
		cfg = &Config{Markets: map[string]*MarketConfig{"crypto": market}, BaseCurrency: "usdt"}
		if err := cfg.NormalizeMarkets(); err != nil || cfg.BaseCurrency != "USDT" {
			t.Fatalf("%s: explicit base_currency: %v %q", name, err, cfg.BaseCurrency)
		}
	}
}
