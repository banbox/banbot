package config

import (
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
)

func TestUnknownKeysAreRejectedWithTheClosestKey(t *testing.T) {
	for _, tc := range []struct{ yaml, want string }{
		{"stake_amout: 5\n", `stake_amout is not a configuration key (did you mean "stake_amount"?)`},
		{"database: {urll: x}\n", `database.urll is not a configuration key (did you mean "url"?)`},
		{"markets: {crypto: {venu: binance}}\n", `markets.crypto.venu is not a configuration key (did you mean "venue"?)`},
		{"accounts: {a: {prod: {api_ky: x}}}\n", `accounts.a.prod.api_ky is not a credential key`},
		{"api_server: {users: [{usr: a}]}\n", `api_server.users[0].usr is not a configuration key`},
	} {
		_, err := ParseSpec([]byte(tc.yaml), "bad.yml", EnvExpandAll())
		if err == nil || !strings.Contains(err.Error(), tc.want) || !strings.Contains(err.Error(), "bad.yml") {
			t.Errorf("%q: error = %v, want %q naming bad.yml", tc.yaml, err, tc.want)
		}
	}
	// open maps and extension keys stay free-form
	for _, ok := range []string{
		"x-common: &c {name: Demo}\nrun_policy: [*c]\n",
		"run_policy: [{name: Demo, custom_param: {any: 1}}]\n",
		"venues: {binance: {anything: 1}}\n",
		"config_version: 2\n",
	} {
		if _, err := ParseSpec([]byte(ok), "ok.yml", EnvExpandAll()); err != nil {
			t.Errorf("%q rejected: %v", ok, err)
		}
	}
}

func TestEnumAndRangeDeclarationsAreEnforced(t *testing.T) {
	for _, bad := range []string{
		"env: live\n", "show_lang_code: fr-FR\n", "stake_amount: -1\n", "api_server: {port: 70000}\n",
		"run_policy: [{name: A, dirt: sideways}]\n", "bt_rules_before_first: later\n",
		"database: {qdb_mem_pct: 2}\n",
	} {
		if _, err := ParseSpec([]byte(bad), "bad.yml", EnvExpandAll()); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	if _, err := ParseSpec([]byte("env: dry_run\nrun_policy: [{name: A, dirt: long}]\n"), "ok.yml", EnvExpandAll()); err != nil {
		t.Fatal(err)
	}
}

func TestDefaultsApplyForRuntimeAndAreRecordedAsOrigins(t *testing.T) {
	spec, err := ParseSpec([]byte("limit_vol_secs: 7\nbase_currency: USDT\nmarkets: {crypto: {venue: binance, type: linear}}\n"), "d.yml", EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	if got := spec.View().PutLimitSecs; got != 0 {
		t.Fatalf("a loaded spec keeps unset keys unset, put_limit_secs = %d", got)
	}
	rt, rtErr := spec.ForRuntime()
	if rtErr != nil {
		t.Fatal(rtErr)
	}
	cfg := rt.View()
	if cfg.LimitVolSecs != 7 || cfg.PutLimitSecs != 180 || cfg.Env != "dry_run" || cfg.ConcurNum != 2 || cfg.SpiderAddr != "127.0.0.1:6789" {
		t.Fatalf("defaults: %+v", cfg)
	}
	if origin, ok := rt.Origin("put_limit_secs"); !ok || origin.Kind != "default" {
		t.Fatalf("default origin = %+v, %v", origin, ok)
	}
	if origin, ok := rt.Origin("limit_vol_secs"); !ok || origin.Kind != "file" {
		t.Fatalf("explicit key origin = %+v, %v", origin, ok)
	}
	if spec.View().PutLimitSecs != 0 || spec.Runtime() || !rt.Runtime() {
		t.Fatal("ForRuntime must not change the source spec")
	}
	if again, _ := rt.ForRuntime(); again != rt {
		t.Fatal("ForRuntime is idempotent")
	}
}

func TestEnvExpansionIsRecordedInOrigins(t *testing.T) {
	t.Setenv("BANBOT_TEST_URL", "postgres://x")
	spec, err := ParseSpec([]byte("database: {url: '${BANBOT_TEST_URL}', max_pool_size: 3}\n"), "e.yml", EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	if o, _ := spec.Origin("database.url"); !o.Env || o.Kind != "file" {
		t.Fatalf("database.url origin = %+v", o)
	}
	if o, _ := spec.Origin("database.max_pool_size"); o.Env {
		t.Fatalf("a literal reads as env: %+v", o)
	}
}

func TestSpecDerivationDoesNotAlias(t *testing.T) {
	spec, err := ParseSpec([]byte("stake_amount: 5\nrun_policy: [{name: A, params: {x: 1}}]\nmarkets: {crypto: {venue: binance}}\n"), "s.yml", EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	derived := spec.Derive(func(c *Config) {
		c.StakeAmount = 9
		c.Policies[0].Params["x"] = 2
		c.Markets["crypto"].Venue = "okx"
	})
	if spec.View().StakeAmount != 5 || spec.View().Policies[0].Params["x"] != 1 || spec.View().Markets["crypto"].Venue != "binance" {
		t.Fatalf("Derive wrote into its source: %+v", spec.View())
	}
	if derived.View().StakeAmount != 9 || derived.View().Policies[0].Params["x"] != 2 {
		t.Fatal("Derive lost the change")
	}
	if !reflect.DeepEqual(spec.Origins(), derived.Origins()) {
		t.Fatal("Derive must keep the provenance")
	}
	run := spec.DeriveForRun(nil)
	if run.View().APIServer != nil || run.View().RPCChannels != nil {
		t.Fatal("DeriveForRun keeps process services")
	}
	other := spec.WithDirs("/d", "/s")
	if other.DataDir() != "/d" || other.StrategyDir() != "/s" || spec.DataDir() == "/d" {
		t.Fatal("WithDirs must copy")
	}
}

// Every Config field is copied by the reflection walk: a field added later needs no hand-written copy.
func TestCloneCopiesEveryExportedField(t *testing.T) {
	cfg := &Config{Name: "n", Pairs: []string{"a"}, WalletAmounts: map[string]float64{"USDT": 1},
		Accounts: map[string]*AccountConfig{"a": {Prod: &ApiSecretConfig{Extra: map[string]any{"k": []any{1}}}}},
		Policies: []*RunPolicyConfig{{Name: "p", More: map[string]any{"m": map[string]any{"z": 1}}}},
		Data:     map[string]any{"archive": "x"}, AccountExecution: map[string]map[string]any{"a": {"store": "s"}}}
	clone := cfg.Clone()
	if !reflect.DeepEqual(cfg, clone) {
		t.Fatalf("clone differs:\n%#v\n%#v", cfg, clone)
	}
	clone.Pairs[0] = "b"
	clone.WalletAmounts["USDT"] = 2
	clone.Accounts["a"].Prod.Extra["k"].([]any)[0] = 2
	clone.Policies[0].More["m"].(map[string]any)["z"] = 2
	clone.AccountExecution["a"]["store"] = "t"
	if cfg.Pairs[0] != "a" || cfg.WalletAmounts["USDT"] != 1 || cfg.Accounts["a"].Prod.Extra["k"].([]any)[0] != 1 ||
		cfg.Policies[0].More["m"].(map[string]any)["z"] != 1 || cfg.AccountExecution["a"]["store"] != "s" {
		t.Fatal("clone shares mutable state with its source")
	}
}

func TestLookupFieldResolvesDeclarations(t *testing.T) {
	for path, want := range map[string]string{
		"database.max_pool_size": "integer", "markets.<label>.type": "string", "accounts.<name>.prod.api_key": "string",
		"stake_amount": "number", "bt_strict": "bool", "run_policy.name": "string",
	} {
		decl, ok := LookupField(path)
		if !ok || decl.Kind != want {
			t.Errorf("%s = %+v, %v; want kind %s", path, decl, ok, want)
		}
	}
	if decl, _ := LookupField("markets.<label>.type"); len(decl.Enum) == 0 || decl.Doc == "" {
		t.Errorf("markets.<label>.type lost its declaration: %+v", decl)
	}
	if _, ok := LookupField("database.nope"); ok {
		t.Error("an undeclared key resolved")
	}
}

func TestAdvancedTablesCoverTheFactorKeys(t *testing.T) {
	for _, key := range append(append([]string{}, factorPolicyKeys...), accountExecutionKeys...) {
		section, _ := advancedSectionOf("run_policy[0]")
		found := false
		for _, k := range section.Keys {
			found = found || k == key
		}
		if !found && !strings.Contains(strings.Join(accountExecutionKeys, " "), key) {
			t.Errorf("%s is neither a factor policy key nor an account execution key", key)
		}
	}
	for _, section := range advancedSections() {
		if len(section.Keys) == 0 {
			t.Errorf("section %s declares no keys", section.Name)
		}
	}
	// every ruled key is declared by at least one section, so the rule table cannot drift from the key lists
	declared := map[string]bool{}
	for _, section := range advancedSections() {
		for _, key := range section.Keys {
			declared[key] = true
		}
	}
	for key := range advancedRules() {
		if !declared[key] {
			t.Errorf("rule for %s but no section accepts the key", key)
		}
	}
}

func TestExtensionKeyAnchorsSurviveLayers(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.yml")
	if err := os.WriteFile(path, []byte("x-defaults: &d {stake_rate: 2}\nrun_policy:\n  - {name: A, <<: *d}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	spec, err := ParseSpecFiles([]string{path}, false, EnvExpandAll())
	if err != nil || spec.View().Policies[0].StakeRate != 2 {
		t.Fatalf("anchor merge: %v", err)
	}
}
