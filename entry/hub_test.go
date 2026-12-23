package entry

import (
	"context"
	"encoding/json"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/hub"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/execution/venue"
)

func TestHubPublicSnapshotDoesNotInheritPrivateAccounts(t *testing.T) {
	cfg := &config.Config{Env: core.RunEnvProd, Markets: map[string]*config.MarketConfig{"crypto": {Venue: "example", Type: "linear", Options: map[string]any{"api_secret": "secret"}}}, Venues: map[string]map[string]any{"example": {"api_key": "secret"}}, Accounts: map[string]*config.AccountConfig{"private": {}}, Policies: []*config.RunPolicyConfig{{Name: "robot"}}}
	original := config.NewSpecWithDirs(cfg, t.TempDir(), "strategies")
	public, err := publicHubSnapshot(original)
	if err != nil {
		t.Fatal(err)
	}
	if len(public.View().Accounts) != 0 || len(public.View().Venues) != 0 || len(public.View().Markets["crypto"].Options) != 0 || public.View().Markets["crypto"].Venue != "example" || len(public.View().Policies) != 0 {
		t.Fatal("public miner inherited private configuration")
	}
	if original.View().Accounts["private"] == nil || len(original.View().Venues) == 0 || len(original.View().Markets["crypto"].Options) == 0 || len(original.View().Policies) == 0 {
		t.Fatal("public snapshot mutated robot configuration")
	}
	if public.DataDir() != original.DataDir() || public.StrategyDir() != original.StrategyDir() {
		t.Fatal("lost storage identity")
	}
	for _, env := range []string{"backtest", "paper", ""} {
		cfg.Env = env
		if _, err := publicHubSnapshot(config.NewSpecWithDirs(cfg, "", "")); err == nil {
			t.Fatalf("hub accepted non-live environment %q", env)
		}
	}
}

func hubConfigFixture() (hub.HubAccountRegistration, HubAccountConfig) {
	d := dnum.RequireFromString
	c := HubAccountConfig{Exchange: "example", Instruments: []venue.BanexgInstrument{{Symbol: "BTC/USDT:USDT", Instrument: ledger.Instrument{ID: "BTC", Version: "v1", Valuation: "linear_perpetual", SettlementCurrency: "USDT", QuantityStep: d("0.01"), PriceTick: d("0.1"), ContractSize: d("1"), MoneyScale: 8}}}, Capital: map[ledger.StrategyID]dnum.Dec{"s": d("100")}, PaperCash: d("1000"), Risk: ledger.PortfolioRisk{MarginRate: d("0.1"), MaxAccountMargin: d("100"), MaxVirtualGross: d("1000"), StrategyGrossLimits: map[ledger.StrategyID]dnum.Dec{"s": d("500")}}}
	return hub.HubAccountRegistration{Account: ledger.AccountKey{VenueSessionIdentity: "example/linear/dry_run", Account: "default", SettlementDomain: "USDT"}, Env: core.RunEnvDryRun}, c
}

func TestHubAccountConfigurationIsExplicitAndEnvironmentIsolated(t *testing.T) {
	for name, mutate := range map[string]func(*hub.HubAccountRegistration, *HubAccountConfig){
		"valid":             func(_ *hub.HubAccountRegistration, _ *HubAccountConfig) {},
		"wrong-environment": func(r *hub.HubAccountRegistration, _ *HubAccountConfig) { r.Env = "backtest" },
		"wrong-identity": func(r *hub.HubAccountRegistration, _ *HubAccountConfig) {
			r.Account.VenueSessionIdentity = "example/linear/prod"
		},
		"paper-with-credentials": func(_ *hub.HubAccountRegistration, c *HubAccountConfig) { c.Credential = &config.AccountConfig{} },
		"paper-with-takeover":    func(_ *hub.HubAccountRegistration, c *HubAccountConfig) { c.Takeover = "s" },
		"missing-capital":        func(_ *hub.HubAccountRegistration, c *HubAccountConfig) { c.Capital = nil },
		"missing-risk":           func(_ *hub.HubAccountRegistration, c *HubAccountConfig) { c.Risk.StrategyGrossLimits = nil },
		"duplicate-instrument": func(_ *hub.HubAccountRegistration, c *HubAccountConfig) {
			c.Instruments = append(c.Instruments, c.Instruments[0])
		},
		"production-without-credentials": func(r *hub.HubAccountRegistration, c *HubAccountConfig) {
			r.Env, r.Account.VenueSessionIdentity = core.RunEnvProd, "example/linear/prod"
			c.PaperCash = dnum.Zero
		},
	} {
		t.Run(name, func(t *testing.T) {
			r, c := hubConfigFixture()
			mutate(&r, &c)
			r.Configuration, _ = json.Marshal(c)
			_, err := decodeHubAccountConfig(r)
			if (err == nil) != (name == "valid") {
				t.Fatalf("unexpected validation: %v", err)
			}
		})
	}
}

func TestHubAccountRejectsUnknownAndTrailingConfiguration(t *testing.T) {
	r, c := hubConfigFixture()
	body, _ := json.Marshal(c)
	for _, input := range []string{string(body) + " {}", strings.TrimSuffix(string(body), "}") + `,"StorePath":"/tmp/untrusted"}`, `null`} {
		r.Configuration = json.RawMessage(input)
		if _, err := decodeHubAccountConfig(r); err == nil {
			t.Fatal("accepted noncanonical or unknown configuration")
		}
	}
}

func TestHubProductionRequiresSharedLeaseDomainBeforeSDKCreation(t *testing.T) {
	r, c := hubConfigFixture()
	r.Env, r.Account.VenueSessionIdentity = core.RunEnvProd, "example/linear/prod"
	c.PaperCash = dnum.Zero
	c.Credential = &config.AccountConfig{Venue: "example", Prod: &config.ApiSecretConfig{APIKey: "request-key", APISecret: "request-secret"}}
	r.Configuration, _ = json.Marshal(c)
	_, err := newHubAccountFactory(t.TempDir(), "", true, false)(context.Background(), r)
	if err == nil || !strings.Contains(err.Error(), "sender lease directory") || strings.Contains(err.Error(), "request-secret") {
		t.Fatalf("missing cutover fence before SDK construction: %v", err)
	}
}

func TestHubInstrumentMetadataIncludesSettlementAndValuation(t *testing.T) {
	_, c := hubConfigFixture()
	declared := c.Instruments[0].Instrument
	expected := declared.Clone()
	expected.Version = "sdk-metadata-version"
	if !hubInstrumentMatches(declared, expected) {
		t.Fatal("declared version is not an SDK metadata version")
	}
	expected.SettlementCurrency = "USDC"
	if hubInstrumentMatches(declared, expected) {
		t.Fatal("cross-settlement declaration accepted")
	}
	expected = declared.Clone()
	expected.Valuation = "spot"
	if hubInstrumentMatches(declared, expected) {
		t.Fatal("incompatible valuation accepted")
	}
}

func TestHubAccountDeclaredLeverageMustFitMarginRate(t *testing.T) {
	r, base := hubConfigFixture()
	for _, tc := range []struct {
		leverage int
		margin   string
		valid    bool
	}{
		{0, "0.1", true}, {5, "0.2", true}, {5, "1", true}, {5, "0.19", false}, {126, "1", false}, {-1, "1", false},
	} {
		c := base
		c.Instruments = slices.Clone(base.Instruments)
		c.Instruments[0].Leverage = tc.leverage
		c.Risk.MarginRate = dnum.RequireFromString(tc.margin)
		r.Configuration, _ = json.Marshal(c)
		decoded, err := decodeHubAccountConfig(r)
		if (err == nil) != tc.valid {
			t.Fatalf("leverage=%d margin=%s: %v", tc.leverage, tc.margin, err)
		}
		if tc.valid && decoded.Instruments[0].Leverage != tc.leverage {
			t.Fatalf("declared leverage lost in registration: %+v", decoded.Instruments[0])
		}
	}
	// An undeclared leverage keeps the registration bytes of existing accounts.
	body, _ := json.Marshal(base)
	if strings.Contains(string(body), "Leverage") {
		t.Fatalf("zero leverage must not change existing registration payloads: %s", body)
	}
}

// The refusal names the differing units: "disagrees" alone cannot be told apart from one venue field to another.
func TestHubInstrumentDiffNamesTheFields(t *testing.T) {
	expected := ledger.Instrument{ID: "BTC/USDT", Valuation: ledger.ValuationSpot, SettlementCurrency: "USDT", MoneyScale: 14, MinSteps: 1}
	declared := expected
	if diff := hubInstrumentDiff(declared, expected); diff != "" {
		t.Fatalf("equal instruments differ: %s", diff)
	}
	declared.MoneyScale = 11
	if diff, want := hubInstrumentDiff(declared, expected), "money_scale declared 11, exchange 14"; diff != want {
		t.Fatalf("diff = %q, want %q", diff, want)
	}
}
