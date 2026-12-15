package market

import (
	"reflect"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banexg"
)

func credsTestConfig() *config.Config {
	return &config.Config{
		Markets: map[string]*config.MarketConfig{"alpha": {Venue: "fakex", Type: banexg.MarketLinear}},
		Accounts: map[string]*config.AccountConfig{
			"main": {
				Venue: "fakex",
				Prod: &config.ApiSecretConfig{APIKey: "pk", APISecret: "ps", Password: "pp", UID: "acct-1", Token: "pt",
					Extra: map[string]interface{}{"refresh_token": "pr", "signer": map[string]interface{}{"path": "a.pem"}}},
				Test: &config.ApiSecretConfig{APIKey: "tk", APISecret: "ts", Extra: map[string]interface{}{"refresh_token": "tr"}},
			},
			"watch": {Venue: "fakex", NoTrade: true, Prod: &config.ApiSecretConfig{Token: "wt", UID: "acct-2",
				Extra: map[string]interface{}{"account_no": 7}}},
			"other": {Venue: "elsewhere", Prod: &config.ApiSecretConfig{APIKey: "ok", Token: "ot"}},
		},
	}
}

func newCredsTestMarkets(t *testing.T, cfg *config.Config, opts MarketOptions) map[string]map[string]interface{} {
	t.Helper()
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"fakex": brokerBuilder}}
	opts.New = factory.New
	markets, err := NewMarkets(cfg, opts)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(markets.Close)
	if len(factory.calls) != 1 {
		t.Fatalf("factory calls = %d, want 1", len(factory.calls))
	}
	creds, ok := factory.calls[0].options[banexg.OptAccCreds].(map[string]map[string]interface{})
	if !ok {
		t.Fatalf("%s = %#v", banexg.OptAccCreds, factory.calls[0].options[banexg.OptAccCreds])
	}
	return creds
}

// Every credential field of an account reaches the venue session: uid, token and the venue-specific extras
// included. banexg keeps the keys it does not know in Account.Data.
func TestNewMarketsPassesAllCredentialFieldsToTheVenue(t *testing.T) {
	cfg := credsTestConfig()
	got := newCredsTestMarkets(t, cfg, MarketOptions{Env: core.RunEnvProd, RealAccounts: true})
	want := map[string]map[string]interface{}{
		"main": {
			banexg.OptApiKey: "pk", banexg.OptApiSecret: "ps", banexg.OptPassword: "pp", banexg.OptUID: "acct-1",
			banexg.OptToken: "pt", banexg.OptRefreshToken: "pr", "Signer": map[string]interface{}{"path": "a.pem"},
		},
		"watch": {
			banexg.OptApiKey: "", banexg.OptApiSecret: "", banexg.OptPassword: "", banexg.OptUID: "acct-2",
			banexg.OptToken: "wt", "AccountNo": 7, banexg.OptNoTrade: true,
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("account credentials = %#v\nwant %#v", got, want)
	}
	// the session owns its options: changing them must not reach the configuration
	got["main"]["Signer"].(map[string]interface{})["path"] = "changed"
	if cfg.Accounts["main"].Prod.Extra["signer"].(map[string]interface{})["path"] != "a.pem" {
		t.Fatal("the venue options share the account extras with the configuration")
	}
}

// A test run opens two sessions of the venue: the trading session on the test environment with the test
// credentials only, and the public data session on production without any credential, so a prod key never reaches
// a test host nor a test key a production host.
func TestNewMarketsSelectsCredentialsOfTheEnvironment(t *testing.T) {
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"fakex": brokerBuilder}}
	markets, err := NewMarkets(credsTestConfig(), MarketOptions{Env: core.RunEnvTest, RealAccounts: true, New: factory.New})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(markets.Close)
	if len(factory.calls) != 2 {
		t.Fatalf("factory calls = %d, want the trading and the data session", len(factory.calls))
	}
	var trade, data map[string]interface{}
	for _, call := range factory.calls {
		if call.options[banexg.OptEnv] == core.RunEnvTest {
			trade = call.options
		} else {
			data = call.options
		}
	}
	if trade == nil || data == nil {
		t.Fatalf("want one test session and one production session, got %#v", factory.calls)
	}
	if _, has := data[banexg.OptAccCreds]; has || data[banexg.OptEnv] != nil {
		t.Fatalf("the data session of a test run must be public production: %#v", data)
	}
	if markets.First().Data.Key == markets.First().Trade.Key {
		t.Fatal("the data and the trading session of a test run must be distinct sessions")
	}
	got := trade[banexg.OptAccCreds].(map[string]map[string]interface{})
	want := map[string]interface{}{banexg.OptApiKey: "tk", banexg.OptApiSecret: "ts", banexg.OptPassword: "",
		banexg.OptRefreshToken: "tr"}
	if !reflect.DeepEqual(got["main"], want) {
		t.Fatalf("test credentials = %#v, want %#v", got["main"], want)
	}
	blank := map[string]interface{}{banexg.OptApiKey: "", banexg.OptApiSecret: "", banexg.OptPassword: "", banexg.OptNoTrade: true}
	if !reflect.DeepEqual(got["watch"], blank) {
		t.Fatalf("an account without test credentials got %#v, want %#v", got["watch"], blank)
	}
	for _, creds := range got {
		for _, field := range []string{banexg.OptApiKey, banexg.OptApiSecret, banexg.OptToken} {
			if v, _ := creds[field].(string); v == "pk" || v == "ps" || v == "pt" || v == "wt" {
				t.Fatalf("a production credential reached the test session: %s=%v", field, v)
			}
		}
	}
}

// The production run opens one session for data and orders, never the test environment.
func TestNewMarketsProductionSharesOneSessionWithoutTestOptions(t *testing.T) {
	factory := &venueFactory{build: map[string]func(string) banexg.Venue{"fakex": brokerBuilder}}
	markets, err := NewMarkets(credsTestConfig(), MarketOptions{Env: core.RunEnvProd, RealAccounts: true, New: factory.New})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(markets.Close)
	if len(factory.calls) != 1 || factory.calls[0].options[banexg.OptEnv] != nil || markets.First().Data.Key != markets.First().Trade.Key {
		t.Fatalf("prod calls = %#v", factory.calls)
	}
	creds := factory.calls[0].options[banexg.OptAccCreds].(map[string]map[string]interface{})
	for name, c := range creds {
		if v, _ := c[banexg.OptApiKey].(string); v == "tk" {
			t.Fatalf("account %s carries the test key in production", name)
		}
	}
}

// Outside live trading the tradable accounts collapse into the paper account, which keeps the full credential set.
func TestNewMarketsPaperAccountKeepsAllCredentialFields(t *testing.T) {
	got := newCredsTestMarkets(t, credsTestConfig(), MarketOptions{Env: core.RunEnvProd})
	paper := got[config.DefAcc]
	if paper[banexg.OptUID] != "acct-1" || paper[banexg.OptToken] != "pt" || paper[banexg.OptRefreshToken] != "pr" {
		t.Fatalf("paper account credentials = %#v", paper)
	}
	if _, exists := got["main"]; exists {
		t.Fatalf("a dry run must not bind the account under its own name: %#v", got)
	}
}
