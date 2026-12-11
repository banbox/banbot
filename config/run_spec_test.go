package config

import (
	"bytes"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

func TestWP12APIServerConfigAndRedaction(t *testing.T) {
	spec, err := LoadRunSpec(&CmdArgs{NoDefault: true, DataDir: t.TempDir(), ConfigData: `
time_start: '20240101'
time_end: '20240201'
accounts:
  acc:
    api_server:
      pwd_hash: account-hash
      role: trade
api_server:
  enforce_legacy_write_roles: true
  allow_unauthenticated_chart_api: true
  users:
    - user: old
      pwd: 123
    - user: new
      pwd_hash: user-hash
`}, false)
	if err != nil {
		t.Fatal(err)
	}
	cfg := spec.Config().Root
	server := cfg.APIServer
	if server == nil || !server.EnforceLegacyWriteRoles || !server.AllowUnauthenticatedChartAPI ||
		server.Users[0].Password != "123" || server.Users[1].PasswordHash != "user-hash" ||
		cfg.Accounts["acc"].APIServer.PasswordHash != "account-hash" {
		t.Fatal("API credential and compatibility settings failed to decode")
	}
	safe := cfg.Desensitize()
	if safe.APIServer.Users[0].Password != "" || safe.APIServer.Users[1].PasswordHash != "" ||
		safe.Accounts["acc"].APIServer != nil {
		t.Fatal("sanitized config exposed API credentials")
	}
	public, yamlErr := spec.EffectiveYAML(true)
	if yamlErr != nil {
		t.Fatal(yamlErr)
	}
	if bytes.Contains(public, []byte("user-hash")) || bytes.Contains(public, []byte("account-hash")) {
		t.Fatal("sanitized RunSpec exposed a password hash")
	}
}

func TestRunSpecDisplayTimezoneAndCLIRange(t *testing.T) {
	args := &CmdArgs{
		NoDefault:  true,
		DataDir:    t.TempDir(),
		ConfigData: "display_timezone: Asia/Tokyo\ntime_start: '20260308'\ntime_end: '20260309'\n",
	}
	spec, err := LoadRunSpec(args, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := spec.location.String(); got != "Asia/Tokyo" {
		t.Fatalf("YAML timezone = %s", got)
	}
	if got := time.UnixMilli(spec.value.Root.TimeRange.StartMS).UTC().Format(time.RFC3339); got != "2026-03-08T00:00:00Z" {
		t.Fatalf("YAML range start = %s", got)
	}

	args.TimeZone = "America/New_York"
	args.TimeRange = "20260308-20260309"
	spec, err = LoadRunSpec(args, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := spec.location.String(); got != args.TimeZone {
		t.Fatalf("CLI timezone = %s", got)
	}
	want := spec.value.Root.TimeRange
	if start, end := time.UnixMilli(want.StartMS).UTC().Format(time.RFC3339), time.UnixMilli(want.EndMS).UTC().Format(time.RFC3339); start != "2026-03-08T05:00:00Z" || end != "2026-03-09T04:00:00Z" {
		t.Fatalf("CLI range = %s..%s", start, end)
	}
	raw, yamlErr := spec.EffectiveYAML(false)
	if yamlErr != nil {
		t.Fatal(yamlErr)
	}
	reloaded, err := LoadRunSpec(&CmdArgs{NoDefault: true, ConfigData: string(raw)}, false)
	if err != nil {
		t.Fatal(err)
	}
	if got := reloaded.value.Root.TimeRange; *got != *want || reloaded.location.String() != args.TimeZone {
		t.Fatalf("reloaded range = %+v, location = %s", got, reloaded.location)
	}
	args.TimeZone = "Invalid/Timezone"
	if _, err := LoadRunSpec(args, false); err == nil {
		t.Fatal("accepted an invalid timezone")
	}
}

func TestRunSpecOriginsPathsAndWholePolicyReplacement(t *testing.T) {
	base := migrationFixture(t, "base.yml", "config_version: 2\ntime_start: '20240101'\ntime_end: '20240201'\nexecution: {store: 'base/store', margin_rate: '0.1'}\nrun_policy: [{name: Old, custom: {flag: false}}]\n")
	overlay := migrationFixture(t, "overlay.yml", "config_version: 2\nexecution: {sender_lease_dir: 'leases'}\nrun_policy: [{name: CS, engine: factor, factor: {archive: 'data/chunk.gob'}}]\n")
	args := &CmdArgs{NoDefault: true, DataDir: t.TempDir(), Configs: ArrString{base, overlay}}
	spec, err := LoadRunSpec(args, false)
	if err != nil {
		t.Fatal(err)
	}
	for field, want := range map[string]string{"execution.store": filepath.Join(filepath.Dir(base), "base/store"), "execution.sender_lease_dir": filepath.Join(filepath.Dir(overlay), "leases"), "run_policy[0].factor.archive": filepath.Join(filepath.Dir(overlay), "data/chunk.gob")} {
		got, err := spec.ResolvePath(field)
		if err != nil || got != want {
			t.Fatalf("%s resolved %q, want %q: %v", field, got, want, err)
		}
	}
	if _, ok := spec.Origin("run_policy[0].custom.flag"); ok {
		t.Fatal("whole list replacement retained earlier parameter origins")
	}
	if origin, ok := spec.Origin("execution.margin_rate"); !ok || origin.Source != base {
		t.Fatal("nested overlay discarded surviving field source")
	}
	if !reflect.DeepEqual(spec.Engines(), []string{EngineFactor}) {
		t.Fatal("wrong engine set")
	}
	if args.Inited {
		t.Fatal("load mutated caller args")
	}
}

func TestRunSpecCopiesExportsAndExplicitCLI(t *testing.T) {
	args := &CmdArgs{NoDefault: true, DataDir: t.TempDir(), ConfigData: "time_start: '20240101'\ntime_end: '20240201'\nstake_amount: 100\npairs: [BTC]\nbt_strict: true\nmarkets: {crypto: {venue: binance, type: linear}}\naccounts: {default: {venue: binance, prod: {api_key: secret-key, api_secret: secret-value}}}\nrun_policy: [{name: Demo, custom: {flag: false, values: []}}]\n", ExplicitFlags: map[string]bool{"stake-amount": true, "pairs": true, "bt-strict": true}}
	oldDir := DataDir
	spec, err := LoadRunSpec(args, false)
	if err != nil {
		t.Fatal(err)
	}
	view := spec.Config()
	if view.Root.StakeAmount != 0 || len(view.Root.Pairs) != 0 || view.Root.BTStrict {
		t.Fatal("explicit zero/empty/false CLI did not override")
	}
	view.RunPolicy[0].More["custom"].(map[string]any)["flag"] = true
	view.Root.Accounts["default"].Prod.APIKey = "modified"
	if got := spec.Config().Root.Accounts["default"]; got.Venue != "binance" || got.Prod.APIKey != "secret-key" {
		t.Fatal("mutable account view leaked into immutable spec")
	}
	if spec.Config().RunPolicy[0].More["custom"].(map[string]any)["flag"] != false {
		t.Fatal("mutable config view leaked into immutable spec")
	}
	origins := spec.Origins()
	origins["stake_amount"] = FieldOrigin{Source: "changed"}
	if origin, _ := spec.Origin("stake_amount"); origin.Kind != "cli" {
		t.Fatal("origin view leaked")
	}
	if origin, _ := spec.Origin("run_policy[0].engine"); origin.Kind != "default" {
		t.Fatal("default engine has no derivation source")
	}
	public, err2 := spec.EffectiveYAML(true)
	if err2 != nil {
		t.Fatal(err2)
	}
	if bytes.Contains(public, []byte("secret-key")) || bytes.Contains(public, []byte("secret-value")) {
		t.Fatal("export revealed secrets")
	}
	raw, err2 := spec.EffectiveYAML(false)
	if err2 != nil {
		t.Fatal(err2)
	}
	var fields map[string]any
	if err := yaml.Unmarshal(raw, &fields); err != nil {
		t.Fatal(err)
	}
	if fields["stake_amount"] != 0 || fields["bt_strict"] != false {
		t.Fatal("export omitted explicit zero values")
	}
	if list, ok := fields["pairs"].([]any); !ok || len(list) != 0 {
		t.Fatal("export collapsed explicit empty list")
	}
	first, _ := spec.Hash()
	second, _ := spec.Hash()
	if first == "" || first != second {
		t.Fatal("effective hash is unstable")
	}
	if DataDir != oldDir {
		t.Fatal("unified loading installed process configuration")
	}
}

func TestRunSpecDataDirInlinePathsAndArchiveOnlyResearch(t *testing.T) {
	dir := t.TempDir()
	args := &CmdArgs{NoDefault: true, DataDir: dir, ConfigData: "config_version: 2\nrun_policy: [{name: Custom, engine: factor, factor: {archive: '@/archive.gob'}}]\nexecution: {store: ':memory:'}\n"}
	spec, err := LoadRunSpec(args, false)
	if err != nil {
		t.Fatal(err)
	}
	path, pathErr := spec.ResolvePath("run_policy[0].factor.archive")
	if pathErr != nil || path != filepath.Join(dir, "archive.gob") {
		t.Fatalf("DataDir path: %q, %v", path, pathErr)
	}
	if memory, err := spec.ResolvePath("execution.store"); err != nil || memory != ":memory:" {
		t.Fatal("memory backend treated as a disk path")
	}
	if spec.Config().Root.TimeRange != nil {
		t.Fatal("archive research invented a time range")
	}
	items, _ := os.ReadDir(dir)
	if len(items) != 0 {
		t.Fatal("inline conversion created disk inputs")
	}
	if _, err := spec.RuntimeSnapshot(); err == nil {
		t.Fatal("trading snapshot omitted required exchange validation")
	}
}

func TestRunSpecCLIAndInlineValidationHappensBeforeMigration(t *testing.T) {
	for _, inline := range []string{"run_policy: [{name: CS, engine: factor}, {name: Other, engine: factor}]\n", ""} {
		path := migrationFixture(t, "config.yml", "time_start: '20240101'\nrun_policy: [{name: Demo}]\n")
		args := &CmdArgs{NoDefault: true, DataDir: t.TempDir(), Configs: ArrString{path}, ConfigData: inline, TimeStart: "not-a-time"}
		if _, err := LoadRunSpec(args, false); err == nil {
			t.Fatal("invalid final chain accepted")
		}
		if len(configBackups(t, path)) != 0 {
			t.Fatal("failed final validation created backups")
		}
		raw, _ := os.ReadFile(path)
		if strings.Contains(string(raw), "config_version") {
			t.Fatal("failed final validation migrated source")
		}
	}
}

func TestAdvancedOverridesStrictTypesAndAccountReferences(t *testing.T) {
	for _, block := range []string{
		"data: {unknown: 1}", "data: {page_rows: 1.0}", "data: {page_rows: 0}", "data: {archive: false}",
		"execution: {mode: silent-paper}", "execution: {margin_rate: 'NaN'}", "execution: {margin_rate: -1}", "execution: {accounts: {missing: {store: x}}}",
		"run_policy: [{name: CS, engine: factor, factor: {decision: {interval_ms: '1h'}}}]",
		"run_policy: [{name: CS, engine: factor, factor: {decision: {latency_ms: -1}}}]",
		"run_policy: [{name: CS, engine: factor, factor: {portfolio: {mode: wrong}}}]",
		"run_policy: [{name: CS, engine: factor, factor: {chunks: [{path: x, unknown: 1}]}}]",
		"run_policy: [{name: CS, engine: factor, factor: {snapshot: {typo: 1}}}]",
		"run_policy: [{name: CS, engine: factor, config: {Definition: Custom}}]",
		"run_policy: [{name: CS, engine: factor, factor: {config: {Definition: Custom}}}]",
	} {
		if _, err := ParseUnifiedYAML([]byte("config_version: 2\n"+block+"\n"), "bad.yml"); err == nil {
			t.Fatalf("accepted %s", block)
		}
	}
	for _, block := range []string{
		"data: {archive: x, page_rows: 100, prefetch_rows: 50}",
		"accounts: {a: {}}\nexecution: {accounts: {a: {margin_rate: '0.10000000000000000001'}}}",
		"run_policy: [{name: TS, custom_open_parameter: {any: [null, false]}}]",
	} {
		if _, err := ParseUnifiedYAML([]byte("config_version: 2\n"+block+"\n"), "valid.yml"); err != nil {
			t.Fatalf("rejected %s: %v", block, err)
		}
	}
	if _, err := ParseDurationOverride("bad"); err == nil {
		t.Fatal("invalid duration accepted")
	}
	if _, err := ParseDurationOverride("-1ms"); err == nil {
		t.Fatal("negative duration accepted")
	}
}

func TestRunSpecRejectsStandaloneRunnerConfigBeforeMergingDefaults(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), []byte("run_policy: [{name: momentum-vol, engine: factor}]\n"), 0600); err != nil {
		t.Fatal(err)
	}
	legacy := []byte(`{"Chunks": [{"Path": "archive.gob"}], "StrategyID": "old-factor"}`)
	path := filepath.Join(dir, "runner.json")
	if err := os.WriteFile(path, legacy, 0600); err != nil {
		t.Fatal(err)
	}
	for _, item := range []struct {
		name string
		args CmdArgs
		want string
	}{
		{"file", CmdArgs{DataDir: dir, Configs: ArrString{path}}, "configuration must use YAML"},
		{"inline", CmdArgs{DataDir: dir, ConfigData: string(legacy)}, "not a unified YAML configuration field"},
		{"minimal-inline", CmdArgs{DataDir: dir, ConfigData: `{"Definition":"momentum-vol","Mode":"weights"}`}, "not a unified YAML configuration field"},
		{"lowercase-inline", CmdArgs{DataDir: dir, ConfigData: `{"chunks":[],"snapshot":{}}`}, "not a unified YAML configuration field"},
		{"yaml-runner-inline", CmdArgs{DataDir: dir, ConfigData: "mOdE: weights\n"}, "not a unified YAML configuration field"},
	} {
		t.Run(item.name, func(t *testing.T) {
			if _, err := LoadRunSpec(&item.args, false); err == nil || !strings.Contains(err.Error(), item.want) {
				t.Fatalf("old runner config silently used default strategies: %v", err)
			}
		})
	}
}
