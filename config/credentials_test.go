package config

import (
	"reflect"
	"strings"
	"testing"

	"github.com/banbox/banexg"
	"github.com/banbox/banexg/bex"
)

// The descriptor facts the cases below rely on (banexg exchanges/*/entry.go CredKeys). They are asserted, so a
// descriptor change shows up here instead of as a confusing failure of an unrelated case.
func TestCredentialDescriptorFacts(t *testing.T) {
	want := map[string][]string{
		"binance":    {"ApiKey", "Secret"},
		"okx":        {"ApiKey", "Password", "Secret"},
		"longbridge": {"ApiKey", "Token"},
		"lighter":    {"Secret", "UID|ApiKey"},
	}
	for venue, creds := range want {
		desc, err := bex.Describe(venue)
		if err != nil {
			t.Fatalf("describe %s: %v", venue, err)
		}
		if !reflect.DeepEqual(desc.Creds, creds) {
			t.Fatalf("%s requires %v, want %v", venue, desc.Creds, creds)
		}
	}
}

func TestCheckCredentials(t *testing.T) {
	cases := []struct {
		name, venue string
		secret      *ApiSecretConfig
		want        string
	}{
		{"complete key and secret", "binance", &ApiSecretConfig{APIKey: "k", APISecret: "s"}, ""},
		{"optional fields are not required", "binance", &ApiSecretConfig{APIKey: "k", APISecret: "s", UID: "7", Extra: map[string]interface{}{"x": 1}}, ""},
		{"missing secret", "binance", &ApiSecretConfig{APIKey: "k"}, "venue binance requires credential api_secret"},
		{"missing password", "okx", &ApiSecretConfig{APIKey: "k", APISecret: "s"}, "venue okx requires credential password"},
		{"missing token", "longbridge", &ApiSecretConfig{APIKey: "k", APISecret: "s"}, "venue longbridge requires credential token"},
		{"token present", "longbridge", &ApiSecretConfig{APIKey: "k", Token: "t"}, ""},
		{"several missing, in block order", "okx", &ApiSecretConfig{Token: "t"}, "venue okx requires credentials api_key, api_secret, password"},
		{"nil block misses everything", "longbridge", nil, "venue longbridge requires credentials api_key, token"},
		{"alternative satisfied by uid", "lighter", &ApiSecretConfig{APISecret: "s", UID: "12"}, ""},
		{"alternative satisfied by api_key", "lighter", &ApiSecretConfig{APISecret: "s", APIKey: "3"}, ""},
		{"alternative missing", "lighter", &ApiSecretConfig{APISecret: "s"}, "venue lighter requires credential uid or api_key"},
		{"alternative and field missing", "lighter", &ApiSecretConfig{Token: "t"}, "venue lighter requires credentials api_secret, uid or api_key"},
		{"unregistered venue", "no_such_venue", &ApiSecretConfig{APIKey: "k"}, `unknown venue "no_such_venue"`},
	}
	for _, c := range cases {
		err := CheckCredentials(c.venue, c.secret)
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s: unexpected error %v", c.name, err)
		case c.want != "" && (err == nil || err.Error() != c.want):
			t.Errorf("%s: error = %v, want %q", c.name, err, c.want)
		}
	}
}

// The descriptor is read once per venue: describing a venue instantiates it.
func TestCheckCredentialsCachesTheDescriptor(t *testing.T) {
	calls := 0
	old := describeVenueCreds
	describeVenueCreds = func(venue string) ([]string, error) {
		calls++
		return old(venue)
	}
	venueCredsLock.Lock()
	delete(venueCredsCache, "okx")
	venueCredsLock.Unlock()
	t.Cleanup(func() { describeVenueCreds = old })
	for i := 0; i < 3; i++ {
		if err := CheckCredentials("okx", &ApiSecretConfig{APIKey: "k", APISecret: "s", Password: "p"}); err != nil {
			t.Fatal(err)
		}
	}
	if calls != 1 {
		t.Fatalf("descriptor read %d times, want 1", calls)
	}
}

const credentialMarkets = `
env: dry_run
markets:
  crypto: {venue: binance, type: linear}
  us_stock: {data: eodhd, broker: longbridge}
base_currency: USD
`

func TestCredentialsValidatedAtConfigLoad(t *testing.T) {
	cases := []struct {
		name, accounts, want string
	}{
		{"complete sets", `
  coins: {venue: binance, prod: {api_key: bk, api_secret: bs}, test: {api_key: btk, api_secret: bts}}
  stocks: {venue: longbridge, prod: {api_key: lk, api_secret: ls, token: lt, uid: 1234567, extra: {refresh_token: lr, account_no: 42}}}`, ""},
		{"empty and absent blocks", `
  coins: {venue: binance, prod: {}, test: }
  stocks: {venue: longbridge}
  paper: {}`, ""},
		{"missing token", `
  stocks: {venue: longbridge, prod: {api_key: lk, api_secret: ls}}`,
			"accounts.stocks.prod: venue longbridge requires credential token"},
		{"test block is checked too", `
  coins: {venue: binance, prod: {api_key: bk, api_secret: bs}, test: {api_key: btk}}`,
			"accounts.coins.test: venue binance requires credential api_secret"},
		{"only extras", `
  stocks: {venue: longbridge, prod: {extra: {refresh_token: lr}}}`,
			"accounts.stocks.prod: venue longbridge requires credentials api_key, token"},
		{"unknown key", `
  stocks: {venue: longbridge, prod: {api_keyy: lk, token: lt}}`,
			"accounts.stocks.prod.api_keyy is not a credential key (known: api_key, api_secret, password, uid, token, extra)"},
		{"unknown key in test", `
  coins: {venue: binance, test: {api_key: k, api_secret: s, secret: s}}`,
			"accounts.coins.test.secret is not a credential key"},
		{"block is not a mapping", `
  coins: {venue: binance, prod: key}`, "accounts.coins.prod must be a mapping"},
		{"credential is not a string", `
  coins: {venue: binance, prod: {api_key: [a], api_secret: s}}`, "accounts.coins.prod.api_key must be a string"},
		{"extra is not a mapping", `
  coins: {venue: binance, prod: {api_key: k, api_secret: s, extra: token}}`, "accounts.coins.prod.extra must be a mapping"},
		{"extra names a credential field", `
  coins: {venue: binance, prod: {api_key: k, api_secret: s, extra: {api_key: other}}}`,
			"accounts.coins.prod.extra.api_key: this is a credential field of the block, not an extra"},
	}
	for _, c := range cases {
		snapshot, err := loadMarketsYAML(t, credentialMarkets+"accounts:"+c.accounts+"\n")
		if c.want == "" {
			if err != nil {
				t.Errorf("%s: unexpected error %v", c.name, err)
				continue
			}
			if c.name != "complete sets" {
				continue
			}
			prod := snapshot.View().Accounts["stocks"].Prod
			want := &ApiSecretConfig{APIKey: "lk", APISecret: "ls", Token: "lt", UID: "1234567",
				Extra: map[string]interface{}{"refresh_token": "lr", "account_no": 42}}
			if !reflect.DeepEqual(prod, want) {
				t.Errorf("%s: decoded %#v, want %#v", c.name, prod, want)
			}
			continue
		}
		if err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: error = %v, want it to contain %q", c.name, err, c.want)
		}
	}
}

// An account that is not bound to a venue has nothing to be checked against.
func TestCredentialsOfUnboundAccountAreNotChecked(t *testing.T) {
	cfg := &Config{
		Markets:      map[string]*MarketConfig{"cn_stock": {Data: "tushare"}},
		BaseCurrency: "CNY",
		Accounts:     map[string]*AccountConfig{"main": {Prod: &ApiSecretConfig{APIKey: "k"}}},
	}
	if err := cfg.NormalizeMarkets(); err != nil {
		t.Fatal(err)
	}
	if cfg.Accounts["main"].Venue != "" {
		t.Fatalf("venue = %q, want unbound", cfg.Accounts["main"].Venue)
	}
}

func TestApiSecretConfigEmptyAndHasCredentials(t *testing.T) {
	var none *ApiSecretConfig
	if !none.Empty() || !(&ApiSecretConfig{}).Empty() || !(&ApiSecretConfig{Extra: map[string]interface{}{}}).Empty() {
		t.Fatal("a block without any credential must be empty")
	}
	for name, secret := range map[string]*ApiSecretConfig{
		"api_key": {APIKey: "k"}, "api_secret": {APISecret: "s"}, "password": {Password: "p"}, "uid": {UID: "u"},
		"token": {Token: "t"}, "extra": {Extra: map[string]interface{}{"refresh_token": "r"}},
	} {
		if secret.Empty() {
			t.Errorf("%s: block must not be empty", name)
		}
		if !(&AccountConfig{Prod: secret}).HasCredentials() || !(&AccountConfig{Test: secret}).HasCredentials() {
			t.Errorf("%s: HasCredentials must see the field", name)
		}
	}
}

func TestApiSecretConfigOptions(t *testing.T) {
	var none *ApiSecretConfig
	blank := map[string]interface{}{banexg.OptApiKey: "", banexg.OptApiSecret: "", banexg.OptPassword: ""}
	if got := none.Options(); !reflect.DeepEqual(got, blank) {
		t.Fatalf("nil options = %#v, want %#v", got, blank)
	}
	if got := (&ApiSecretConfig{}).Options(); !reflect.DeepEqual(got, blank) {
		t.Fatalf("empty options = %#v, want %#v", got, blank)
	}
	nested := map[string]interface{}{"path": "a.pem"}
	secret := &ApiSecretConfig{APIKey: "k", APISecret: "s", Password: "p", UID: "u", Token: "t", Extra: map[string]interface{}{
		"refresh_token": "r", "signer": nested, "api_key": "shadow", "no_trade": true, "uid": "shadow",
	}}
	got := secret.Options()
	want := map[string]interface{}{
		banexg.OptApiKey: "k", banexg.OptApiSecret: "s", banexg.OptPassword: "p", banexg.OptUID: "u", banexg.OptToken: "t",
		banexg.OptRefreshToken: "r", "Signer": map[string]interface{}{"path": "a.pem"},
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("options = %#v, want %#v", got, want)
	}
	got["Signer"].(map[string]interface{})["path"] = "changed"
	got[banexg.OptApiKey] = "changed"
	if nested["path"] != "a.pem" || secret.APIKey != "k" {
		t.Fatal("Options shares state with the configuration")
	}
}

func TestApiSecretConfigSecretValues(t *testing.T) {
	secret := &ApiSecretConfig{APIKey: "k", APISecret: "s", Password: "p", UID: "u", Token: "t", Extra: map[string]interface{}{
		"refresh_token": "r", "signer": map[string]interface{}{"keys": []interface{}{"n1", 77}}, "flag": true, "dup": "k",
	}}
	want := []string{"k", "s", "p", "t", "r", "n1", "77"}
	if got := secret.SecretValues(); !reflect.DeepEqual(got, want) {
		t.Fatalf("secret values = %v, want %v", got, want)
	}
	var none *ApiSecretConfig
	if got := none.SecretValues(); got != nil {
		t.Fatalf("nil secret values = %v", got)
	}
}

func credentialTestAccounts() map[string]*AccountConfig {
	return map[string]*AccountConfig{"main": {
		Venue: "longbridge",
		Prod: &ApiSecretConfig{APIKey: "k", Token: "t", UID: "u",
			Extra: map[string]interface{}{"refresh_token": "r", "signer": map[string]interface{}{"path": "a.pem"}}},
		Test: &ApiSecretConfig{APIKey: "tk", Token: "tt", Extra: map[string]interface{}{"refresh_token": "tr"}},
	}}
}

func TestAccountClonesDoNotShareExtra(t *testing.T) {
	src := credentialTestAccounts()
	clones := map[string]map[string]*AccountConfig{
		"cloneAccountConfigs":           cloneAccountConfigs(src),
		"CloneAccountConfigsForRuntime": CloneAccountConfigsForRuntime(src),
		"Snapshot.View":                 NewSnapshot(&Config{Accounts: src}).View().Accounts,
	}
	for name, accounts := range clones {
		got := accounts["main"]
		if !reflect.DeepEqual(got.Prod, src["main"].Prod) || !reflect.DeepEqual(got.Test, src["main"].Test) {
			t.Fatalf("%s: credentials changed: %#v", name, got.Prod)
		}
		got.Prod.Extra["refresh_token"] = "changed"
		got.Prod.Extra["signer"].(map[string]interface{})["path"] = "changed"
		got.Test.Extra["added"] = true
		got.Prod.Token = "changed"
		want := credentialTestAccounts()["main"]
		if !reflect.DeepEqual(src["main"], want) {
			t.Fatalf("%s: the clone shares credentials with its source: %#v", name, src["main"].Prod)
		}
	}
	var none *ApiSecretConfig
	if none.Clone() != nil {
		t.Fatal("clone of nil must be nil")
	}
}

var credentialSecrets = []string{"KEY-MATERIAL", "SECRET-MATERIAL", "PASS-MATERIAL", "TOKEN-MATERIAL", "REFRESH-MATERIAL",
	"SIGNER-MATERIAL", "4242424242", "TEST-KEY-MATERIAL", "TEST-EXTRA-MATERIAL"}

const credentialSecretYAML = credentialMarkets + `
accounts:
  main:
    venue: longbridge
    prod:
      api_key: KEY-MATERIAL
      api_secret: SECRET-MATERIAL
      password: PASS-MATERIAL
      uid: ACCOUNT-ID
      token: TOKEN-MATERIAL
      extra: {refresh_token: REFRESH-MATERIAL, signer: {pem: SIGNER-MATERIAL}, account_no: 4242424242}
    test:
      api_key: TEST-KEY-MATERIAL
      token: TOKEN-MATERIAL
      extra: {plain_name: TEST-EXTRA-MATERIAL}
`

func TestDesensitizedDumpCarriesNoCredential(t *testing.T) {
	snapshot, err := loadMarketsYAML(t, credentialSecretYAML)
	if err != nil {
		t.Fatal(err)
	}
	cfg := snapshot.View()
	if cfg.Accounts["main"].Prod.Extra["refresh_token"] != "REFRESH-MATERIAL" {
		t.Fatalf("extra was not loaded: %#v", cfg.Accounts["main"].Prod)
	}
	data, err := cfg.Desensitize().DumpYaml()
	if err != nil {
		t.Fatal(err)
	}
	text := string(data)
	for _, secret := range append([]string{"ACCOUNT-ID"}, credentialSecrets...) {
		if strings.Contains(text, secret) {
			t.Errorf("desensitized dump contains %s:\n%s", secret, text)
		}
	}
	if !strings.Contains(text, "venue: longbridge") {
		t.Fatalf("desensitized dump lost the account binding:\n%s", text)
	}
	if cfg.Accounts["main"].Prod.Token != "TOKEN-MATERIAL" {
		t.Fatal("Desensitize changed its source")
	}
}

func TestEffectiveYAMLRedactsCredentials(t *testing.T) {
	spec, err := LoadRunSpec(&CmdArgs{NoDefault: true, DataDir: t.TempDir(),
		ConfigData: "time_start: '20240101'\ntime_end: '20240201'\n" + credentialSecretYAML}, false)
	if err != nil {
		t.Fatal(err)
	}
	public, yamlErr := spec.EffectiveYAML(true)
	if yamlErr != nil {
		t.Fatal(yamlErr)
	}
	text := string(public)
	for _, secret := range credentialSecrets {
		if strings.Contains(text, secret) {
			t.Errorf("redacted export contains %s:\n%s", secret, text)
		}
	}
	// the account id is an identifier and the keys stay readable
	for _, kept := range []string{"uid: ACCOUNT-ID", "refresh_token: <redacted>", "plain_name: <redacted>", "account_no: <redacted>", "signer: <redacted>"} {
		if !strings.Contains(text, kept) {
			t.Errorf("redacted export lacks %q:\n%s", kept, text)
		}
	}
	private, yamlErr := spec.EffectiveYAML(false)
	if yamlErr != nil {
		t.Fatal(yamlErr)
	}
	for _, secret := range credentialSecrets {
		if !strings.Contains(string(private), secret) {
			t.Errorf("unredacted export lost %s", secret)
		}
	}
}
