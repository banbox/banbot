package entry

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/store"
	"github.com/banbox/banexg"
)

func testnetAccountCredential(prod, test *config.ApiSecretConfig) *config.AccountConfig {
	return &config.AccountConfig{Venue: "binance", Prod: prod, Test: test}
}

// Each real environment reads only its own credential block: a production key never registers a testnet account and
// the reverse, and the refusal names the environment without echoing a secret.
func TestHubAccountCredentialsComeFromTheEnvironmentBlock(t *testing.T) {
	prodOnly := testnetAccountCredential(&config.ApiSecretConfig{APIKey: "PROD-KEY", APISecret: "PROD-SECRET"}, nil)
	testOnly := testnetAccountCredential(nil, &config.ApiSecretConfig{APIKey: "TEST-KEY", APISecret: "TEST-SECRET"})
	for _, c := range []struct {
		env     string
		account *config.AccountConfig
		want    string // "" = accepted
	}{
		{core.RunEnvTest, prodOnly, "missing TESTNET credentials"},
		{core.RunEnvProd, testOnly, "missing production credentials"},
		{core.RunEnvTest, testOnly, ""},
		{core.RunEnvProd, prodOnly, ""},
	} {
		err := checkHubAccountCredentials(HubAccountConfig{Exchange: "binance", Credential: c.account}, c.env)
		switch {
		case c.want == "" && err != nil:
			t.Errorf("%s with its own block: %v", c.env, err)
		case c.want != "" && (err == nil || !strings.Contains(err.Error(), c.want)):
			t.Errorf("%s with the other environment's block: %v, want %q", c.env, err, c.want)
		case err != nil && (strings.Contains(err.Error(), "KEY") || strings.Contains(err.Error(), "SECRET")):
			t.Errorf("refusal leaks a credential: %v", err)
		}
	}
	if got := hubSecretStrings(testOnly, "binance", core.RunEnvTest); !strings.Contains(strings.Join(got, ","), "TEST-KEY") {
		t.Fatalf("the testnet registration redacts %v", got)
	}
	if got := hubSecretStrings(prodOnly, "binance", core.RunEnvTest); strings.Contains(strings.Join(got, ","), "PROD-KEY") {
		t.Fatalf("a production secret was selected for a testnet registration: %v", got)
	}
}

// A testnet Hub account is checked like a production one (the account check is not a dry-run skip) and needs the
// shared lease directory before any venue session is built.
func TestHubTestnetAccountIsVerifiedAndFenced(t *testing.T) {
	f := &accountCheckFake{access: &banexg.AccountAccess{TradeKnown: true, TradeAllowed: false, PosMode: banexg.PosModeOneWay}}
	req := accountCheckRequest(core.RunEnvTest)
	if err := verifyHubProductionAccount(f, req, testnetAccountCredential(nil, &config.ApiSecretConfig{APIKey: "K", APISecret: "S"}), "binance", ""); err == nil || f.calls == 0 {
		t.Fatalf("a testnet account must be verified like production: err=%v calls=%d", err, f.calls)
	}
	r, c := hubConfigFixture()
	r.Env, r.Account.VenueSessionIdentity = core.RunEnvTest, "example/linear/test"
	c.PaperCash = dnum.Zero
	c.Credential = &config.AccountConfig{Venue: "example", Test: &config.ApiSecretConfig{APIKey: "request-key", APISecret: "request-secret"}}
	r.Configuration, _ = json.Marshal(c)
	_, err := newHubAccountFactory(t.TempDir(), "", true, false)(context.Background(), r)
	if err == nil || !strings.Contains(err.Error(), "TESTNET requires an explicit absolute sender lease directory") || strings.Contains(err.Error(), "request-secret") {
		t.Fatalf("testnet account without the shared lease directory: %v", err)
	}
	// a testnet registration cannot carry the production identity and vice versa
	r.Account.VenueSessionIdentity = "example/linear/prod"
	if _, err := decodeHubAccountConfig(r); err == nil {
		t.Fatal("a test registration under a production venue-session identity was accepted")
	}
}

// The Hub keeps testnet and production registrations apart: the same account key under another environment is a
// different registration and is refused rather than merged.
func TestHubAcceptsTestEnvironmentAndKeepsItApart(t *testing.T) {
	if !hub.ValidEnv("test") || !hub.ValidEnv("prod") || !hub.ValidEnv("dry_run") || hub.ValidEnv("paper") || hub.ValidEnv("") {
		t.Fatal("hub environments")
	}
	r, c := hubConfigFixture()
	r.Env, r.Account.VenueSessionIdentity = core.RunEnvTest, "example/linear/test"
	c.PaperCash = dnum.Zero
	c.Credential = &config.AccountConfig{Venue: "example", Test: &config.ApiSecretConfig{APIKey: "k", APISecret: "s"}}
	r.Configuration, _ = json.Marshal(c)
	if _, err := decodeHubAccountConfig(r); err != nil {
		t.Fatalf("a valid testnet registration: %v", err)
	}
	prodKey := ledger.AccountKey{VenueSessionIdentity: "example/linear/prod", Account: r.Account.Account, SettlementDomain: r.Account.SettlementDomain}
	if hubAccountDirectory("/root", r.Account) == hubAccountDirectory("/root", prodKey) || store.SenderIdentity(r.Account) == store.SenderIdentity(prodKey) {
		t.Fatal("the testnet and the production Hub account share a directory or a sender lease")
	}
}

// The start gate: a testnet run needs a test environment on every trading venue, reads the `test` credential block and
// plans like a production run otherwise.
func TestTestnetRunPlanAndInspection(t *testing.T) {
	ok := strings.Replace(timeSeriesExecutionYAML(), "env: prod", "env: test", 1)
	ok = strings.Replace(ok, "accounts: {default: {}}", "accounts: {default: {venue: binance, test: {api_key: tk, api_secret: ts}}}", 1)
	plan, err := NewRunPlan(planSpec(t, ok), CommandTrade)
	if err != nil || plan.Env != core.RunEnvTest || len(plan.Accounts) != 1 {
		t.Fatalf("a testnet run on binance must plan: %+v %v", plan, err)
	}
	if res := InspectLiveRunSpec(planSpec(t, ok), InspectOptions{SkipStrategyNames: true}); res.Failed() {
		t.Fatalf("testnet inspection: %+v", res.Problems)
	}
	// production credentials never stand in for the test block
	prodKeys := strings.Replace(ok, "test: {api_key: tk, api_secret: ts}", "prod: {api_key: pk, api_secret: ps}", 1)
	res := InspectLiveRunSpec(planSpec(t, prodKeys), InspectOptions{SkipStrategyNames: true})
	found := false
	for _, p := range res.Problems {
		found = found || p.Code == config.CodeAccountCredentials && p.Field == "accounts.default.test" && strings.Contains(p.Message, config.TestnetMarker)
	}
	if !found {
		t.Fatalf("a prod-only account must fail a testnet run on accounts.default.test: %+v", res.Problems)
	}
	// a venue without a test environment fails the start with the typed issue and never falls back to production
	noTestnet := strings.NewReplacer("venue: binance", "venue: mexc").Replace(ok)
	_, planErr := NewRunPlan(planSpec(t, noTestnet), CommandTrade)
	issues := config.IssuesOf(planErr)
	if len(issues) != 1 || issues[0].Code != config.CodeVenueNoTestnet || issues[0].Field != "markets.crypto.venue" {
		t.Fatalf("mexc testnet plan error: %v", planErr)
	}
	// the same venue in production is not refused by this rule
	if _, err := NewRunPlan(planSpec(t, strings.Replace(noTestnet, "env: test", "env: prod", 1)), CommandTrade); err != nil {
		t.Fatalf("mexc in production: %v", err)
	}
}

func TestTestnetCredentialMessageNamesTheEnvironment(t *testing.T) {
	if got := envNoun(core.RunEnvTest); got != "TESTNET" {
		t.Fatal(got)
	}
	if got := envNoun(core.RunEnvProd); got != "production" {
		t.Fatal(got)
	}
	for env, want := range map[string]string{core.RunEnvTest: "TESTNET", core.RunEnvProd: "PROD", core.RunEnvDryRun: "DRY_RUN"} {
		if got := config.EnvLabel(env); got != want {
			t.Fatalf("EnvLabel(%s) = %s", env, got)
		}
	}
}
