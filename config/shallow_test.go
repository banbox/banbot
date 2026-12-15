package config

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The v0.5.7 template uses the removed single-venue keys: it is rejected with the key to use instead, and the
// same template with only those keys rewritten to `markets`/`venues` still loads with its legacy sizing.
func TestV05ConfigTemplateNeedsOnlyTheMarketsRewrite(t *testing.T) {
	t.Setenv("OPENAI_API_KEY", "test-key") // ${VAR} without a default must be set
	raw, err := os.ReadFile("testdata/v0.5.7.yml")
	if err != nil {
		t.Fatal(err)
	}
	path := migrationFixture(t, "config.yml", string(raw))
	if err := os.Chmod(path, 0400); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.Chmod(path, 0600) })
	_, loadErr := LoadSpec(&LoadOptions{NoDefault: true, Configs: []string{path}}, false)
	want := "`contract_type` is no longer a configuration key: set `kind` (perp / future / option) on the market entry under `markets`"
	if loadErr == nil || !strings.Contains(loadErr.Short(), want) || !strings.Contains(loadErr.Short(), path) {
		t.Fatalf("v0.5.7 template error = %v, want %q naming %s", loadErr, want, path)
	}
	actual, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(raw, actual) {
		t.Fatalf("load changed source: %v", err)
	}
	items, err := os.ReadDir(filepath.Dir(path))
	if err != nil || len(items) != 1 {
		t.Fatalf("read-only load created files: %v", err)
	}

	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	exchange := fields["exchange"].(map[string]any)
	venue := exchange["name"].(string)
	quotes := fields["stake_currency"].([]any)
	fields["markets"] = map[string]any{"crypto": map[string]any{"venue": venue, "type": fields["market_type"], "quote": quotes}}
	fields["venues"] = map[string]any{venue: exchange[venue]}
	fields["base_currency"] = quotes[0]
	for key := range removedRootKeys {
		delete(fields, key)
	}
	// keys no code reads any more (UpgradeRemovedKeys): the strict load rejects them
	for _, key := range []string{"account_pull_secs", "odbook_ttl", "put_limit_secs", "margin_add_rate", "bt_in_live"} {
		delete(fields, key)
	}
	for _, item := range fields["llm_models"].(map[string]any) {
		for _, key := range []string{"timeout_rate", "prompt_price", "completion_price", "cache_price"} {
			delete(item.(map[string]any), key)
		}
	}
	for _, item := range fields["accounts"].(map[string]any) {
		account := item.(map[string]any)
		for env, secret := range account[venue].(map[string]any) {
			account[env] = secret
		}
		delete(account, venue)
		account["venue"] = venue
	}
	rewritten, err := yaml.Marshal(fields)
	if err != nil {
		t.Fatal(err)
	}
	spec, loadErr := LoadSpec(&LoadOptions{NoDefault: true, Env: EnvExpandAll(), Configs: []string{migrationFixture(t, "config.yml", string(rewritten))}}, false)
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if spec.View().Policies[0].Engine != EngineTimeSeries || spec.View().Policies[0].CapitalWeight != nil {
		t.Fatal("legacy sizing changed")
	}
	root := spec.View()
	account := root.Accounts["user1"]
	if root.Markets["crypto"].Venue != "binance" || root.Markets["crypto"].Type != "spot" ||
		!reflect.DeepEqual(root.Markets["crypto"].Quote, []string{"USDT", "TUSD"}) || root.BaseCurrency != "USDT" ||
		root.Venues["binance"]["fees"] == nil || account.Venue != "binance" ||
		account.Prod.APIKey != "vvv" || account.Test.APISecret != "vvv" || account.APIServer.Role != "admin" {
		t.Fatalf("rewritten template lost market, venue or account fields: %#v", root)
	}
	snapshot, loadErr := spec.ForRuntime()
	if loadErr != nil {
		t.Fatal(loadErr)
	}
	if view := snapshot.View(); view.Markets["crypto"].Profile != "crypto" || view.Accounts["user1"].Venue != "binance" {
		t.Fatalf("rewritten template was not normalized: %#v", view.Markets["crypto"])
	}
}

func TestUnmarkedPoliciesRetainStrategyKeysThroughExport(t *testing.T) {
	raw := []byte(`time_start: '20240101'
run_policy:
  - name: Legacy
    id: {custom: [null, false]}
    account: strategy-parameter
    capital_weight: 'not-a-budget'
    factor: [custom, values]
    archive: '../user-value'
`)
	old, err := ParseYmlConfig(raw, "legacy.yml")
	if err != nil {
		t.Fatal(err)
	}
	spec, err := LoadSpec(&LoadOptions{NoDefault: true, ConfigData: string(raw)}, false)
	if err != nil {
		t.Fatal(err)
	}
	view := spec.View()
	if !reflect.DeepEqual(old.Policies, view.Policies) {
		t.Fatal("legacy More changed")
	}
	exported, exportErr := spec.EffectiveYAML(false)
	if exportErr != nil {
		t.Fatal(exportErr)
	}
	if bytes.Contains(exported, []byte("config_version:")) || bytes.Contains(exported, []byte("engine: time_series")) {
		t.Fatalf("export reinterprets legacy More:\n%s", exported)
	}
	copy, err := ParseSpec(exported, "copy.yml", EnvExpandAll())
	if err != nil || !reflect.DeepEqual(copy.View().Policies[0].More, old.Policies[0].More) {
		t.Fatalf("round trip changed More: %v", err)
	}
}

func TestShallowFactorAliasesCanonicalOriginsAndAccounts(t *testing.T) {
	base := migrationFixture(t, "base.yml", "accounts: {a: {leverage: 3, venue: binance, prod: {api_key: key, api_secret: secret}}}\nexecution: {history: global.sqlite, margin_rate: '0.1'}\n")
	overlay := migrationFixture(t, "overlay.yml", "execution: {accounts: {a: {history: cold/a.sqlite}}}\nrun_policy: [{name: CS, engine: factor, account: a, factor: {archive: input.gob, portfolio: {k: 3}}}]\n")
	spec, err := LoadSpec(&LoadOptions{NoDefault: true, Configs: []string{base, overlay}}, false)
	if err != nil {
		t.Fatal(err)
	}
	for field, relative := range map[string]string{"run_policy[0].archive": "input.gob", "accounts.a.history": "cold/a.sqlite"} {
		path, pathErr := spec.ResolvePath(field)
		origin, ok := spec.Origin(field)
		if pathErr != nil || path != filepath.Join(filepath.Dir(overlay), relative) || !ok || origin.Source != overlay {
			t.Fatalf("canonical origin %s: %s %v %v", field, path, origin, pathErr)
		}
	}
	cfg := spec.View()
	if cfg.Accounts["a"].Leverage != 3 || cfg.Accounts["a"].Venue != "binance" || cfg.Accounts["a"].Prod.APIKey != "key" || cfg.AccountExecution["a"]["history"] != "cold/a.sqlite" {
		t.Fatal("account execution displaced legacy account fields")
	}
	if _, exists := cfg.Execution["accounts"]; exists {
		t.Fatal("second account map survived normalization")
	}
	raw, marshalErr := yaml.Marshal(spec)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	copy, err := ParseSpec(raw, "copy.yml", EnvExpandAll())
	if err != nil || !reflect.DeepEqual(cfg, copy.View()) {
		t.Fatalf("shallow config round trip differs: %v\n%s", err, raw)
	}
	effective, exportErr := spec.EffectiveYAML(true)
	if exportErr != nil {
		t.Fatal(exportErr)
	}
	var fields map[string]any
	if err := yaml.Unmarshal(effective, &fields); err != nil {
		t.Fatal(err)
	}
	if _, exists := fields["config_version"]; exists {
		t.Fatal("export requires version marker")
	}
	policy := fields["run_policy"].([]any)[0].(map[string]any)
	if _, exists := policy["factor"]; exists {
		t.Fatal("export retains factor wrapper")
	}
	if bytes.Contains(effective, []byte("api_key: key")) || bytes.Contains(effective, []byte("api_secret: secret")) {
		t.Fatal("shallow export leaked secrets")
	}
	path := migrationFixture(t, "effective.yml", string(effective))
	reloaded, err := LoadSpec(&LoadOptions{NoDefault: true, Configs: []string{path}}, false)
	if err != nil {
		t.Fatal(err)
	}
	before, _ := spec.ResolvePath("accounts.a.history")
	after, pathErr := reloaded.ResolvePath("accounts.a.history")
	if pathErr != nil || before != after {
		t.Fatal("exported relative path lost its source directory")
	}
}

func TestShallowConfigRejectsConflictsAndInvalidAdvancedValues(t *testing.T) {
	for _, raw := range []string{
		"run_policy: [{name: CS, engine: factor, archive: flat, factor: {archive: nested}}]",
		"accounts: {a: {history: flat}}\nexecution: {accounts: {a: {history: nested}}}",
		"execution: {accounts: {missing: {history: cold.sqlite}}}",
		"accounts: {a: {margin_rate: 'NaN'}}",
		"accounts: {a: {store: null}}",
		"run_policy: [{name: CS, engine: factor, expressions: {frequency: 1h}}]",
		"run_policy: [{name: CS, engine: factor, decision: {latency_ms: -1}}]",
	} {
		if _, err := ParseSpec([]byte(raw), "invalid.yml", EnvExpandAll()); err == nil {
			t.Fatalf("accepted %s", raw)
		}
	}
	for _, raw := range []string{
		"{run_policy: [{name: Demo, account: custom-value}]}",
		"x-template: &p {name: Demo, id: {legacy: true}}\nrun_policy: [*p]",
		"x-fields: &p {factor: [custom]}\nrun_policy: [{name: Demo, <<: *p}]",
	} {
		if _, err := ParseSpec([]byte(raw), "old.yml", EnvExpandAll()); err != nil {
			t.Fatalf("rejected old YAML syntax %s: %v", raw, err)
		}
	}
}

func TestExplicitTimeSeriesIdentitySurvivesMarkerlessRoundTrip(t *testing.T) {
	u, err := ParseSpec([]byte("accounts: {a: {}}\nrun_policy: [{name: TS, engine: time_series, id: ts, account: a, capital_weight: 0.5}]"), "ts.yml", EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	raw, marshalErr := yaml.Marshal(u)
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	if strings.Contains(string(raw), "config_version") || !strings.Contains(string(raw), "engine: time_series") {
		t.Fatalf("identity activation lost:\n%s", raw)
	}
	again, err := ParseSpec(raw, "copy.yml", EnvExpandAll())
	if err != nil || !reflect.DeepEqual(u.View(), again.View()) {
		t.Fatalf("TS identity round trip changed: %v", err)
	}
}

func TestLegacyParsersRejectUnsupportedMarkerlessExecution(t *testing.T) {
	for _, raw := range []string{
		"accounts: {a: {}}\nrun_policy: [{name: TS, engine: time_series, account: a, capital_weight: 0.5}]",
		"run_policy: [{name: CS, engine: factor, archive: input.gob}]",
		"accounts: {a: {history: cold.sqlite}}\nrun_policy: [{name: TS}]",
	} {
		if _, err := ParseYmlConfig([]byte(raw), "new.yml"); err == nil {
			t.Fatalf("legacy parser silently accepted new execution semantics: %s", raw)
		}
		path := migrationFixture(t, "new.yml", raw)
		if _, err := ParseConfigs([]string{path}, false); err == nil {
			t.Fatalf("legacy file parser silently accepted new execution semantics: %s", raw)
		}
	}
}

func TestFactorNestedListsUseTheirOwnFieldValidation(t *testing.T) {
	valid := "run_policy: [{name: CS, engine: factor, chunks: [{path: bars.gob, from: 0, to: 1000}], research: {labels: [{name: forward_return, kind: return, horizon: 1}]}}]"
	if _, err := ParseSpec([]byte(valid), "factor.yml", EnvExpandAll()); err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{
		strings.Replace(valid, "horizon: 1", "horizon: 0", 1),
		strings.Replace(valid, "path: bars.gob", "unexpected: bars.gob", 1),
		strings.Replace(valid, "name: forward_return", "unexpected: forward_return", 1),
	} {
		if _, err := ParseSpec([]byte(invalid), "factor.yml", EnvExpandAll()); err == nil {
			t.Fatalf("accepted invalid nested list: %s", invalid)
		}
	}
}

// `engine` is a reserved run_policy key: a value that names no known engine is a configuration error (never a
// strategy parameter that silently runs the policy on the time-series engine).
func TestPolicyEngineIsReservedAndMustBeKnown(t *testing.T) {
	cases := map[string]struct{ doc, want string }{
		"typo":        {"run_policy: [{name: A, engine: facter}]\n", `did you mean "factor"`},
		"unknown":     {"run_policy: [{name: A, engine: custom-engine}]\n", "known engines: factor, time_series"},
		"not string":  {"run_policy: [{name: A, engine: [factor]}]\n", "must be one of factor, time_series"},
		"marked typo": {"config_version: 2\nrun_policy: [{name: A, engine: facter}]\n", `unsupported engine "facter"`},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := ParseSpec([]byte("time_start: '20240101'\n"+tc.doc), "e.yml", EnvExpandAll())
			if err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("err = %v, want %q", err, tc.want)
			}
			issues := IssuesOf(err)
			if len(issues) == 0 || issues[0].Code != CodePolicyEngine || issues[0].Field != "run_policy[0].engine" {
				t.Fatalf("issues = %+v, want %s at run_policy[0].engine", issues, CodePolicyEngine)
			}
		})
	}
}

// The upgrader does not guess the engine of a policy: a typo is reported for review and the file stays invalid.
func TestUpgradeReportsUnknownPolicyEngine(t *testing.T) {
	_, report, err := UpgradeConfig([]byte("time_start: '20240101'\nrun_policy: [{name: A, engine: facter}]\n"), EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	if report.Valid || report.Changed || len(report.Review) != 1 || report.Review[0].Key != "run_policy[0].engine" ||
		!strings.Contains(report.Review[0].Reason, `did you mean "factor"`) {
		t.Fatalf("report = %+v", report)
	}
}
