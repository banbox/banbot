package tool

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

const secretSentinel = "SECRET_SENTINEL"

// secretHeader puts credentials into every sample so that no output can echo them.
const secretHeader = `database: {url: 'postgresql://admin:` + secretSentinel + `@127.0.0.1:1/test', db_type: postgres}
accounts: {default: {prod: {api_key: ` + secretSentinel + `, api_secret: ` + secretSentinel + `}}}
venues: {binance: {api_token: ` + secretSentinel + `}}
`

const goodBody = `base_currency: USDT
time_start: "20240101"
time_end: "20240201"
markets:
  crypto: {venue: binance, type: linear}
run_policy:
  - {name: NoSuchStrategy, run_timeframes: [1h]}
`

var validateSamples = []struct {
	name, yaml string
	skip       bool
}{
	{"ok_skip_strategy_names", secretHeader + goodBody, true},
	{"strategy_not_found", secretHeader + goodBody, false},
	{"unknown_key", secretHeader + goodBody + "bad_key: 1\n", false},
	{"enum_and_range", secretHeader + goodBody + "env: bogus\nleverage: -3\n", false},
	{"market_type", secretHeader + strings.Replace(goodBody, "type: linear", "type: nope", 1), false},
	{"yaml_syntax", "[" + secretSentinel, false},
	{"time_range_required", secretHeader + strings.Replace(goodBody, "time_start: \"20240101\"\n", "", 1), false},
	{"factor_definition_skipped", secretHeader + goodBody[:strings.Index(goodBody, "run_policy")] +
		"data: {pit_policy: static-approximation}\nexecution: {funding_policy: explicit-zero}\n" +
		"run_policy:\n  - {name: NoSuchFactor, engine: factor, factor: {definition: no-such-definition}}\n", true},
	{"factor_definition_not_found", secretHeader + goodBody[:strings.Index(goodBody, "run_policy")] +
		"data: {pit_policy: static-approximation}\nexecution: {funding_policy: explicit-zero}\n" +
		"run_policy:\n  - {name: NoSuchFactor, engine: factor, factor: {definition: no-such-definition}}\n", false},
}

func runValidate(t *testing.T, yaml string, skip bool) *ValidateConfigResult {
	t.Helper()
	return ValidateConfig(&config.LoadOptions{ConfigData: yaml, NoDefault: true}, skip)
}

func TestValidateConfigGolden(t *testing.T) {
	got := make(map[string]*ValidateConfigResult)
	for _, tc := range validateSamples {
		got[tc.name] = runValidate(t, tc.yaml, tc.skip)
	}
	raw, err := json.MarshalIndent(got, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	raw = append(raw, '\n')
	const path = "testdata/validate_config.golden.json"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, want) {
		t.Fatalf("validate-config JSON changed (UPDATE_GOLDEN=1 regenerates): %v\n%s", err, raw)
	}
	for name, res := range got {
		if res.SchemaVersion != ValidateConfigSchemaVersion || res.Problems == nil || res.Engines == nil {
			t.Fatalf("%s: incomplete result %+v", name, res)
		}
	}
}

func TestValidateConfigNeverEchoesSecrets(t *testing.T) {
	samples := append([]struct {
		name, yaml string
		skip       bool
	}{}, validateSamples...)
	samples = append(samples, struct {
		name, yaml string
		skip       bool
	}{"unknown_venue", secretHeader + strings.Replace(goodBody, "venue: binance", "venue: no_such_venue", 1), false})
	for _, tc := range samples {
		raw, _ := json.Marshal(runValidate(t, tc.yaml, tc.skip))
		if strings.Contains(string(raw), secretSentinel) || strings.Contains(string(raw), "postgresql://") {
			t.Fatalf("%s leaked a secret: %s", tc.name, raw)
		}
	}
}

func TestValidateConfigStableCodesAndFields(t *testing.T) {
	for _, tc := range []struct {
		yaml, code, field string
		skip              bool
	}{
		{secretHeader + strings.Replace(goodBody, "venue: binance", "venue: no_such_venue", 1), "venue_unknown", "markets.crypto.venue", true},
		{secretHeader + goodBody, "strategy_not_found", "run_policy[0].name", false},
		{secretHeader + goodBody + "bad_key: 1\n", "unknown_key", "bad_key", true},
	} {
		res := runValidate(t, tc.yaml, tc.skip)
		if res.OK || len(res.Problems) == 0 || res.Problems[0].Code != tc.code || res.Problems[0].Field != tc.field ||
			res.Problems[0].Severity != config.SeverityError {
			t.Fatalf("%s: %+v", tc.code, res)
		}
	}
}

func TestSkipStrategyNamesOnlySkipsTheStrategyChecks(t *testing.T) {
	if res := runValidate(t, secretHeader+goodBody, true); !res.OK || res.StrategyCount != 1 {
		t.Fatalf("skip: %+v", res)
	}
	if res := runValidate(t, secretHeader+goodBody, false); res.OK {
		t.Fatalf("a missing strategy passed: %+v", res)
	}
	// pure configuration rules still run with the skip
	if res := runValidate(t, secretHeader+goodBody+"env: bogus\n", true); res.OK {
		t.Fatalf("skip hid a config error: %+v", res)
	}
}

func TestValidateConfigCommandPrintsTheResultAndExitsNonZero(t *testing.T) {
	cmd := NewValidateConfig()
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs([]string{"--json", "--no-default", "--config-data", secretHeader + goodBody})
	err := cmd.Execute()
	var envelope struct {
		Version int
		Data    ValidateConfigResult
	}
	if json.Unmarshal(out.Bytes(), &envelope) != nil || envelope.Data.OK || err == nil || envelope.Version != 1 ||
		envelope.Data.Problems[0].Code != "strategy_not_found" {
		t.Fatalf("err=%v out=%s", err, out.String())
	}
}
