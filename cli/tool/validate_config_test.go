package tool

import (
	"bytes"
	"encoding/json"
	"github.com/banbox/banbot/cli/cmdkit"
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
	return ValidateConfig(&config.LoadOptions{ConfigData: yaml, NoDefault: true, Env: config.EnvExpandAll()}, skip)
}

func TestValidateConfigGolden(t *testing.T) {
	got := make(map[string]*ValidateConfigResult)
	for _, tc := range validateSamples {
		got[tc.name] = runValidate(t, tc.yaml, tc.skip)
	}
	raw, err := json.MarshalIndent(cmdkit.NormalizeEmptyCollections(got), "", "  ")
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

func TestValidateConfigUserLevelWarnsAboutLiteralCredentials(t *testing.T) {
	t.Setenv("BANBOT_TEST_KEY_REF", "from-env-"+secretSentinel)
	user := goodBody +
		"accounts: {default: {prod: {api_key: " + secretSentinel + ", api_secret: '${BANBOT_TEST_KEY_REF}'}}}\n" +
		"venues: {binance: {api_token: " + secretSentinel + ", fee: 0.1}}\n" +
		"database: {url: 'postgresql://admin:" + secretSentinel + "@127.0.0.1:1/test', db_type: postgres}\n"
	res := ValidateConfig(&config.LoadOptions{ConfigData: user, NoDefault: true, Env: config.EnvExpandAll(), UserLevel: true}, true)
	fields := map[string]config.Issue{}
	for _, p := range res.Problems {
		if p.Code == config.CodeSecretInUserConfig {
			fields[p.Field] = p
		}
	}
	for _, want := range []string{"accounts.default.prod.api_key", "venues.binance.api_token", "database.url"} {
		if p, ok := fields[want]; !ok || p.Severity != config.SeverityWarning {
			t.Fatalf("%s not reported as a warning: %+v", want, res.Problems)
		}
	}
	if _, ok := fields["accounts.default.prod.api_secret"]; ok {
		t.Fatalf("an env reference was reported: %+v", res.Problems)
	}
	if _, ok := fields["venues.binance.fee"]; ok {
		t.Fatalf("a non-credential was reported: %+v", res.Problems)
	}
	raw, _ := json.Marshal(res)
	if strings.Contains(string(raw), secretSentinel) {
		t.Fatalf("leaked a secret: %s", raw)
	}
	// the same document is silent when it is not marked user-level
	plain := ValidateConfig(&config.LoadOptions{ConfigData: user, NoDefault: true, Env: config.EnvExpandAll()}, true)
	for _, p := range plain.Problems {
		if p.Code == config.CodeSecretInUserConfig {
			t.Fatalf("worker-level config warned: %+v", p)
		}
	}
}

func TestValidateConfigMissingEnvVarIsATypedError(t *testing.T) {
	res := runValidate(t, goodBody+"accounts: {default: {prod: {api_key: '${BANBOT_TEST_UNSET_VAR_X}'}}}\n", true)
	if res.OK || len(res.Problems) != 1 || res.Problems[0].Code != config.CodeEnvVarMissing ||
		res.Problems[0].Field != "accounts.default.prod.api_key" {
		t.Fatalf("%+v", res)
	}
}

// A configuration that is deployed or stored, not back-tested, carries no time range: validating it for
// "config" must not ask for one, while the backtest purpose still does. A range that is present is checked.
func TestValidateConfigForConfigNeedsNoTimeRange(t *testing.T) {
	noRange := secretHeader + strings.Replace(strings.Replace(goodBody, "time_start: \"20240101\"\n", "", 1), "time_end: \"20240201\"\n", "", 1)
	load := func() *config.LoadOptions {
		return &config.LoadOptions{ConfigData: noRange, NoDefault: true, Env: config.EnvExpandAll()}
	}
	if res := ValidateConfigFor(load(), ValidateForBacktest, true); res.OK || res.Problems[0].Code != config.CodeTimeRangeRequired {
		t.Fatalf("backtest purpose: %+v", res)
	}
	res := ValidateConfigFor(load(), ValidateForConfig, true)
	if !res.OK || res.StrategyCount != 1 || len(res.Engines) != 1 || res.Engines[0] != config.EngineTimeSeries {
		t.Fatalf("config purpose: %+v", res)
	}
	// the configuration rules still run, and a stated range is still validated
	bad := &config.LoadOptions{ConfigData: noRange + "env: bogus\n", NoDefault: true, Env: config.EnvExpandAll()}
	if res := ValidateConfigFor(bad, ValidateForConfig, true); res.OK {
		t.Fatalf("config purpose hid a config error: %+v", res)
	}
	badRange := &config.LoadOptions{ConfigData: noRange + "time_start: not-a-date\n", NoDefault: true, Env: config.EnvExpandAll()}
	if res := ValidateConfigFor(badRange, ValidateForConfig, true); res.OK || res.Problems[0].Code != config.CodeTimeInvalid {
		t.Fatalf("a stated range must be validated: %+v", res)
	}
	// the command flag
	cmd := NewValidateConfig()
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs([]string{"--json", "--for", "config", "--no-default", "--config-data", noRange})
	if err := cmd.Execute(); err != nil || !strings.Contains(out.String(), `"ok":true`) {
		t.Fatalf("--for config: %v %s", err, out.String())
	}
}

func TestValidateConfigNoEnvExpandRejectsReferences(t *testing.T) {
	t.Setenv("W20_SECRET", "Zq9-leak-Xv7")
	doc := goodBody + "bt_slippage_bps: ${W20_SECRET}\n"
	run := func(args ...string) string {
		cmd := NewValidateConfig()
		cmd.SilenceUsage, cmd.SilenceErrors = true, true
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetErr(&bytes.Buffer{})
		cmd.SetArgs(append([]string{"--json", "--no-default", "--skip-strategy-names", "--config-data", doc}, args...))
		_ = cmd.Execute()
		return out.String()
	}
	if got := run("--no-env-expand"); !strings.Contains(got, config.CodeEnvExpandDisabled) || strings.Contains(got, "Zq9-leak-Xv7") {
		t.Fatalf("disabled: %s", got)
	}
	if got := run(); strings.Contains(got, config.CodeEnvExpandDisabled) || strings.Contains(got, "Zq9-leak-Xv7") {
		t.Fatalf("default expands and still never echoes: %s", got)
	}
}

// TestValidateConfigListsAreAlwaysArrays: engines and problems encode as [] (never null) for every --for purpose,
// including a configuration without any policy.
func TestValidateConfigListsAreAlwaysArrays(t *testing.T) {
	for _, purpose := range []string{ValidateForBacktest, ValidateForConfig, ValidateForLive} {
		for name, body := range map[string]string{"no policies": "base_currency: USDT\n", "bad": "bad_key: 1\n", "unparsable": "[x"} {
			load := &config.LoadOptions{ConfigData: body, NoDefault: true, Env: config.EnvExpandAll()}
			raw, err := json.Marshal(ValidateConfigFor(load, purpose, true))
			if err != nil {
				t.Fatal(err)
			}
			var top map[string]json.RawMessage
			if err := json.Unmarshal(raw, &top); err != nil {
				t.Fatal(err)
			}
			for _, field := range []string{"engines", "problems"} {
				if v := string(top[field]); !strings.HasPrefix(v, "[") {
					t.Errorf("--for %s (%s): %s = %s", purpose, name, field, v)
				}
			}
		}
	}
}
