package tool

import (
	"bytes"
	"encoding/json"
	"github.com/banbox/banbot/cli/cmdkit"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

// liveHeader carries credentials in every sample so that no output can echo them.
const liveHeader = `database: {url: 'postgresql://admin:` + secretSentinel + `@127.0.0.1:1/test', db_type: postgres}
`

// liveBody is a time-series live configuration without a time range. The strategy is not compiled in (skip).
const liveBody = `base_currency: USDT
env: prod
markets:
  crypto: {venue: binance, type: linear}
accounts:
  main: {venue: binance, prod: {api_key: ` + secretSentinel + `, api_secret: ` + secretSentinel + `}}
pairs: ['BTC/USDT:USDT']
wallet_amounts: {USDT: 1000}
run_policy:
  - {name: NoSuchStrategy, run_timeframes: [1h]}
`

var liveSamples = []struct {
	name, yaml string
	skip       bool
}{
	{"ok_no_time_range", liveHeader + liveBody, true},
	{"strategy_not_found", liveHeader + liveBody, false},
	{"prod_partial_credentials", liveHeader + strings.Replace(liveBody, "prod: {api_key: "+secretSentinel+", api_secret: "+secretSentinel+"}", "prod: {api_key: "+secretSentinel+"}", 1), true},
	{"prod_without_credentials", liveHeader + strings.Replace(liveBody, "prod: {api_key: "+secretSentinel+", api_secret: "+secretSentinel+"}", "prod: {}", 1), true},
	{"testnet_without_test_credentials", liveHeader + strings.Replace(liveBody, "env: prod", "env: test", 1), true},
	{"testnet_with_test_credentials", liveHeader + strings.Replace(strings.Replace(liveBody, "env: prod", "env: test", 1), "{venue: binance, prod:", "{venue: binance, test:", 1), true},
	{"testnet_venue_without_test_environment", liveHeader + strings.NewReplacer("env: prod", "env: test", "binance", "mexc", "{venue: mexc, prod:", "{venue: mexc, test:").Replace(liveBody), true},
	// a plain bot configuration needs no execution block: the engine derives the declaration (shown in execution[])
	{"plain_bot_prod_derives_execution", liveHeader + liveBody, true},
	{"plain_bot_dry_run_leverage", liveHeader + strings.Replace(strings.Replace(liveBody, "env: prod", "env: dry_run\nleverage: 3\nstake_amount: 100", 1), "prod: {api_key: "+secretSentinel+", api_secret: "+secretSentinel+"}", "prod: {}", 1), true},
	{"plain_bot_spot_pair", liveHeader + strings.Replace(liveBody, "BTC/USDT:USDT", "BTC/USDT", 1), true},
	{"execution_wallet_missing_currency", liveHeader + strings.Replace(liveBody, "wallet_amounts: {USDT: 1000}", "wallet_amounts: {BUSD: 1000}", 1), true},
	{"execution_no_instruments", liveHeader + strings.Replace(liveBody, "pairs: ['BTC/USDT:USDT']\n", "", 1), true},
	{"execution_invalid_values", liveHeader + liveBody + "execution: {margin_rate: '2', max_virtual_gross: '0', funding_policy: explicit-zero}\n", true},
	{"unknown_role_and_channel", liveHeader + liveBody + "api_server: {users: [{user: u, acc_roles: {main: boss}}]}\nrpc_channels: {c: {type: nope}}\n", true},
	{"dry_run_needs_no_credentials", liveHeader + strings.Replace(strings.Replace(liveBody, "env: prod", "env: dry_run", 1), "prod: {api_key: "+secretSentinel+", api_secret: "+secretSentinel+"}", "prod: {}", 1), true},
	{"bind_multi_venue_dry_run_unbound_account", bindSample("dry_run", bindTwoVenues, "  default: {}\n", bindPolicy), true},
	{"bind_multi_venue_dry_run_account_per_venue", bindSample("dry_run", bindTwoVenues, "  bn: {venue: binance}\n  by: {venue: bybit}\n", bindPolicy), true},
	{"bind_multi_venue_dry_run_explicit_policy_accounts", bindSample("dry_run", bindTwoVenues, "  bn: {venue: binance}\n  by: {venue: bybit}\n", bindPolicies("bn", "by")), true},
	{"bind_multi_venue_dry_run_market_without_account", bindSample("dry_run", bindTwoVenues, "  bn: {venue: binance}\n", bindPolicy), true},
	{"bind_multi_venue_prod_account_per_venue", bindSample("prod", bindTwoVenues, "  bn: {venue: binance"+bindCreds+"}\n  by: {venue: bybit"+bindCreds+"}\n", bindPolicy), true},
	{"bind_multi_venue_prod_unbound_account", bindSample("prod", bindTwoVenues, "  main: {"+bindCreds[2:]+"}\n", bindPolicy), true},
	{"bind_same_venue_unbound_accounts", bindSample("prod", bindSameVenue, "  cash: {venue: binance"+bindCreds+"}\n  fut: {venue: binance"+bindCreds+"}\n", bindPolicy), true},
	{"bind_same_venue_account_per_market_type", bindSample("prod", bindSameVenue, "  cash: {market_type: spot"+bindCreds+"}\n  fut: {market_type: linear"+bindCreds+"}\n", bindPolicy), true},
	{"bind_same_venue_dry_run_account_per_market_type", bindSample("dry_run", bindSameVenue, "  cash: {market_type: spot}\n  fut: {market_type: linear}\n", bindPolicy), true},
	{"bind_same_venue_market_type_not_traded", bindSample("prod", bindSameVenue, "  cash: {market_type: spot"+bindCreds+"}\n", bindPolicy), true},
	{"bind_same_venue_market_type_data_only", bindSample("prod", bindSameVenue, "  cash: {market_type: spot"+bindCreds+"}\n", "  - {name: S, run_timeframes: [1h], markets: [spot]}\n"), true},
	// the root leverage applies to the contract account only; the spot account derives leverage 1 (fully paid)
	{"leverage_not_applied_to_spot_account", bindSample("dry_run", bindSameVenue, "  cash: {market_type: spot, wallet_amounts: {USDT: 400}}\n  fut: {market_type: linear, wallet_amounts: {USDT: 400}}\n", bindPolicies("cash", "fut")+"leverage: 2\n"), true},
	{"spot_account_leverage_above_one", bindSample("dry_run", bindSameVenue, "  cash: {market_type: spot, leverage: 3, wallet_amounts: {USDT: 400}}\n", bindPolicies("cash")), true},
	// no database.url: the report is the local default backend (a timescale one is machine independent)
	{"no_database_url_local_default", strings.Replace(liveBody, "base_currency", "database: {db_type: timescale}\nbase_currency", 1), true},
	{"bind_market_type_without_market", bindSample("prod", bindSameVenue, "  cash: {market_type: inverse"+bindCreds+"}\n", bindPolicy), true},
}

// bindHeader is the common part of the account binding samples: a time-series policy per account listed in policies.
func bindSample(env, markets, accounts, policies string) string {
	return liveHeader + "base_currency: USDT\nenv: " + env + "\nmarkets:\n" + markets + "accounts:\n" + accounts +
		"pairs: ['BTC/USDT', 'BTC/USDT:USDT']\nwallet_amounts: {USDT: 1000}\nrun_policy:\n" + policies
}

const (
	bindTwoVenues = "  bn: {venue: binance, type: linear, profile: crypto}\n  by: {venue: bybit, type: linear, profile: crypto}\n"
	bindSameVenue = "  spot: {venue: binance, type: spot, profile: crypto}\n  perp: {venue: binance, type: linear, profile: crypto}\n"
	// the capital of every prod account is its own: the top-level amount is one budget that is never split
	bindCreds  = ", wallet_amounts: {USDT: 400}, prod: {api_key: " + secretSentinel + ", api_secret: " + secretSentinel + "}"
	bindPolicy = "  - {name: S, run_timeframes: [1h]}\n"
)

func bindPolicies(accounts ...string) string {
	var out string
	for _, account := range accounts {
		out += "  - {engine: time_series, name: S, run_timeframes: [1h], account: " + account + "}\n"
	}
	return out
}

func runValidateLive(t *testing.T, yaml string, skip bool) *ValidateConfigResult {
	t.Helper()
	return ValidateConfigFor(&config.LoadOptions{ConfigData: yaml, NoDefault: true, Env: config.EnvExpandAll()}, ValidateForLive, skip)
}

func TestValidateConfigLiveGolden(t *testing.T) {
	// the report reads the data directory (BanDataDir): pin it to an empty one with an execution/ folder so the
	// golden does not depend on the host environment
	dataDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dataDir, "execution"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("BanDataDir", dataDir)
	got := make(map[string]*ValidateConfigResult)
	for _, tc := range liveSamples {
		got[tc.name] = runValidateLive(t, tc.yaml, tc.skip)
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(got), "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	const path = "testdata/validate_config_live.golden.json"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, want) {
		t.Fatalf("validate-config --for live JSON changed (UPDATE_GOLDEN=1 regenerates): %v\n%s", err, raw)
	}
	if strings.Contains(string(raw), secretSentinel) || strings.Contains(string(raw), "postgresql://") {
		t.Fatalf("leaked a secret: %s", raw)
	}
	for name, res := range got {
		if res.SchemaVersion != ValidateConfigSchemaVersion || res.Problems == nil || res.Engines == nil {
			t.Fatalf("%s: incomplete result %+v", name, res)
		}
		for _, p := range res.Problems {
			if p.Code == config.CodeTimeRangeRequired {
				t.Fatalf("%s: live asked for a time range", name)
			}
		}
	}
	if !got["ok_no_time_range"].OK || !got["dry_run_needs_no_credentials"].OK {
		t.Fatalf("good samples failed: %+v %+v", got["ok_no_time_range"], got["dry_run_needs_no_credentials"])
	}
	// warnings do not fail the validation, errors do
	if res := got["unknown_role_and_channel"]; res.OK {
		t.Fatalf("an unknown channel type passed: %+v", res)
	}
}
