package entry

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
)

// bindingFakes opens a fresh fake venue per session, typed by the market type option, as a live start does.
func bindingFakes(name string, options map[string]interface{}) (banexg.Venue, *errs.Error) {
	marketType, _ := options[banexg.OptMarketType].(string)
	return newEntryFakeVenue(name, marketType, entryFakePerp("BTC", "USDT")), nil
}

func bindingConfig(env string, markets map[string]*config.MarketConfig, accounts map[string]*config.AccountConfig) *config.Config {
	cfg := &config.Config{Env: env, BaseCurrency: "USDT", Markets: markets, Accounts: accounts}
	if err := cfg.NormalizeMarkets(); err != nil {
		panic(err)
	}
	return cfg
}

// The static account binding of `validate-config --for live` and the start's resolveAccountVenue are one
// resolution: for a table of configurations they bind the same markets, or both refuse with the same typed issue.
func TestStaticBindingAndStartResolveTheSameWay(t *testing.T) {
	crypto := func(venue, marketType string) *config.MarketConfig {
		return &config.MarketConfig{Venue: venue, Type: marketType, Profile: "crypto"}
	}
	cases := []struct {
		name     string
		env      string
		markets  map[string]*config.MarketConfig
		accounts map[string]*config.AccountConfig
		account  string
		labels   string // bound markets, "" = refused
		code     string
	}{
		{"single venue, bare account", core.RunEnvDryRun, map[string]*config.MarketConfig{"perp": crypto("binance", "linear")}, nil, "default", "perp", ""},
		{"two venues, bare paper account", core.RunEnvDryRun, map[string]*config.MarketConfig{"a": crypto("binance", "linear"), "b": crypto("bybit", "linear")}, map[string]*config.AccountConfig{"default": {}}, "default", "", config.CodeAccountVenue},
		{"two venues, no account declared", core.RunEnvDryRun, map[string]*config.MarketConfig{"a": crypto("binance", "linear"), "b": crypto("bybit", "linear")}, nil, "default", "", config.CodeAccountVenue},
		{"two venues, account per venue", core.RunEnvDryRun, map[string]*config.MarketConfig{"a": crypto("binance", "linear"), "b": crypto("bybit", "linear")}, map[string]*config.AccountConfig{"one": {Venue: "binance"}, "two": {Venue: "bybit"}}, "two", "b", ""},
		{"same venue, bare account", core.RunEnvDryRun, map[string]*config.MarketConfig{"s": crypto("binance", "spot"), "p": crypto("binance", "linear")}, map[string]*config.AccountConfig{"main": {Venue: "binance"}}, "main", "", config.CodeAccountMarketType},
		{"same venue, spot account", core.RunEnvDryRun, map[string]*config.MarketConfig{"s": crypto("binance", "spot"), "p": crypto("binance", "linear")}, map[string]*config.AccountConfig{"cash": {MarketType: "spot"}, "fut": {MarketType: "linear"}}, "cash", "s", ""},
		{"same venue, linear account", core.RunEnvDryRun, map[string]*config.MarketConfig{"s": crypto("binance", "spot"), "p": crypto("binance", "linear")}, map[string]*config.AccountConfig{"cash": {MarketType: "spot"}, "fut": {MarketType: "linear"}}, "fut", "p", ""},
		{"same venue, options split the session", core.RunEnvDryRun, map[string]*config.MarketConfig{"x": crypto("binance", "linear"), "y": {Venue: "binance", Type: "linear", Profile: "crypto", Options: map[string]any{"timeout": 5}}}, map[string]*config.AccountConfig{"main": {}}, "main", "", config.CodeAccountSession},
		{"live, same venue, account per type", core.RunEnvProd, map[string]*config.MarketConfig{"s": crypto("binance", "spot"), "p": crypto("binance", "linear")}, map[string]*config.AccountConfig{"cash": {MarketType: "spot", Prod: &config.ApiSecretConfig{APIKey: "k", APISecret: "s"}}, "fut": {MarketType: "linear", Prod: &config.ApiSecretConfig{APIKey: "k", APISecret: "s"}}}, "fut", "p", ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := bindingConfig(tc.env, tc.markets, tc.accounts)
			static, issue := cfg.BindAccount(tc.account)
			markets, err := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{Env: tc.env, RealAccounts: core.RealEnv(tc.env), NetDisable: true, New: bindingFakes})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(markets.Close)
			started, startErr := resolveAccountVenue(cfg, markets, tc.account)
			if tc.code != "" {
				var typed *config.Issue
				if issue == nil || issue.Code != tc.code || startErr == nil || !errors.As(startErr, &typed) || typed.Code != tc.code || typed.Field != issue.Field {
					t.Fatalf("static %+v, start %v: want both refused with %s", issue, startErr, tc.code)
				}
				return
			}
			if issue != nil || startErr != nil {
				t.Fatalf("static %+v, start %v: want both to bind", issue, startErr)
			}
			if got := strings.Join(static.Labels, ","); got != tc.labels {
				t.Fatalf("static binding = %s, want %s", got, tc.labels)
			}
			var traded []string
			for _, market := range started.Markets {
				traded = append(traded, market.Label)
			}
			slices.Sort(traded)
			if strings.Join(traded, ",") != tc.labels || started.VenueID != static.Venue {
				t.Fatalf("start binds %v on %s, static %s on %s", traded, started.VenueID, tc.labels, static.Venue)
			}
		})
	}
}
