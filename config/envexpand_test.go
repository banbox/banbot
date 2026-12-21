package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banexg/errs"
)

func parseLayer(t *testing.T, yml string) (*Spec, *errs.Error) {
	t.Helper()
	return ParseSpec([]byte(yml), "e.yml", EnvExpandAll())
}

func TestEnvExpansionContract(t *testing.T) {
	t.Setenv("BB_KEY", "k$ey{1}")
	t.Setenv("BB_PORT", "7")
	t.Setenv("BB_EMPTY", "")
	spec, err := parseLayer(t, `
database:
  url: 'postgres://u:p@h/db'
  max_pool_size: ${BB_PORT}
accounts:
  a:
    prod: {api_key: "${BB_KEY}", api_secret: 'pre-${BB_EMPTY:-dflt}-$${BB_KEY}-$HOME-$'}
    # comment ${BB_NOT_SET_COMMENT}
`)
	if err != nil {
		t.Fatal(err)
	}
	prod := spec.View().Accounts["a"].Prod
	if prod.APIKey != "k$ey{1}" {
		t.Fatalf("api_key = %q", prod.APIKey)
	}
	if prod.APISecret != "pre-dflt-${BB_KEY}-$HOME-$" {
		t.Fatalf("escape / bare $ / default: %q", prod.APISecret)
	}
	if spec.View().Database.MaxPoolSize != 7 {
		t.Fatalf("plain scalar is typed after expansion: %d", spec.View().Database.MaxPoolSize)
	}
	if o, _ := spec.Origin("accounts.a.prod.api_key"); !o.Env {
		t.Fatalf("origin = %+v", o)
	}
}

func TestEnvExpansionAppliesToEveryStringFieldNotKeys(t *testing.T) {
	t.Setenv("BB_VAL", "usdt")
	spec, err := parseLayer(t, "base_currency: ${BB_VAL}\nmarkets: {'${BB_NOT_SET_KEY}': {venue: binance, type: linear}}\n")
	if err != nil {
		t.Fatal(err)
	}
	if spec.View().BaseCurrency != "usdt" {
		t.Fatal(spec.View().BaseCurrency)
	}
	if _, ok := spec.View().Markets["${BB_NOT_SET_KEY}"]; !ok {
		t.Fatalf("map keys must not be expanded: %v", spec.View().Markets)
	}
}

func TestEnvExpansionMissingVariableIsTypedAndNeverEchoesValues(t *testing.T) {
	t.Setenv("BB_SET", "TOPSECRETVALUE")
	_, err := parseLayer(t, "accounts: {a: {prod: {api_key: '${BB_SET}', api_secret: '${BB_GONE}', password: '${BB_GONE2}'}}}\nbase_currency: '${BB_BAD-NAME}'\nleverage: x\n")
	issues := IssuesOf(err)
	if err == nil || len(issues) != 3 {
		t.Fatalf("want 3 issues, got %v", err)
	}
	got := map[string]string{}
	for _, issue := range issues {
		got[issue.Field] = issue.Code
		if strings.Contains(issue.Message, "TOPSECRETVALUE") || issue.Severity != SeverityError {
			t.Fatalf("bad issue %+v", issue)
		}
	}
	if got["accounts.a.prod.api_secret"] != CodeEnvVarMissing || got["accounts.a.prod.password"] != CodeEnvVarMissing ||
		got["base_currency"] != CodeEnvVarInvalid {
		t.Fatalf("%v", got)
	}
	if !strings.Contains(err.Error(), "BB_GONE") {
		t.Fatalf("the variable name belongs in the message: %v", err)
	}
	// set but empty counts as missing; an unterminated reference is invalid
	t.Setenv("BB_EMPTY2", "")
	for yml, code := range map[string]string{
		"base_currency: ${BB_EMPTY2}\n": CodeEnvVarMissing,
		"base_currency: 'ab${CD'\n":     CodeEnvVarInvalid,
	} {
		if issues := IssuesOf(func() error { _, e := parseLayer(t, yml); return e }()); len(issues) != 1 || issues[0].Code != code {
			t.Fatalf("%q: %+v", yml, issues)
		}
	}
}

func TestEnvExpansionLLMModelsAndStoredSnapshots(t *testing.T) {
	t.Setenv("BB_LLM_KEY", "llm-key")
	spec, err := parseLayer(t, "llm_models: {m1: {api_type: openai, api_key: '${BB_LLM_KEY}', base_url: 'http://x'}}\n")
	if err != nil || spec.View().LLMModels["m1"].APIKey != "llm-key" {
		t.Fatalf("%v", err)
	}
	// a stored snapshot is read leniently: a missing variable is a warning and expands empty
	stored, warnings, err := ParseStored([]byte("base_currency: '${BB_STORED_GONE}'\n"), "stored.yml", EnvExpandAll())
	if err != nil || stored == nil || len(warnings) == 0 || !strings.Contains(warnings[0], "BB_STORED_GONE") {
		t.Fatalf("stored: %v %v", warnings, err)
	}
}

func TestLayerOrderLocalOverridesBaseAndConfigOverridesLocal(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	write("config.yml", "base_currency: AAA\nleverage: 1\ntime_start: \"20240101\"\ntime_end: \"20240201\"\n")
	write("config.local.yml", "base_currency: BBB\naccounts: {w: {prod: {api_key: lk, api_secret: ls}}}\n")
	user := write("user.yml", "leverage: 3\n")
	spec, err := LoadSpec(&LoadOptions{DataDir: dir, Configs: ArrString{user}, UserLevel: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	cfg := spec.View()
	if cfg.BaseCurrency != "BBB" || cfg.Leverage != 3 || cfg.Accounts["w"].Prod.APIKey != "lk" {
		t.Fatalf("layer order: %+v", cfg)
	}
	if len(spec.LayerIssues()) != 0 {
		t.Fatalf("the worker-level files and a credential-free user file warn: %+v", spec.LayerIssues())
	}
	// the user file with a literal credential warns, the datadir files never do
	user = write("user2.yml", "accounts: {u: {prod: {api_key: literal-1}}}\n")
	spec, err = LoadSpec(&LoadOptions{DataDir: dir, Configs: ArrString{user}, UserLevel: true}, false)
	if err != nil {
		t.Fatal(err)
	}
	issues := spec.LayerIssues()
	if len(issues) != 1 || issues[0].Code != CodeSecretInUserConfig || issues[0].Field != "accounts.u.prod.api_key" ||
		strings.Contains(issues[0].Message, "literal-1") {
		t.Fatalf("%+v", issues)
	}
}

func TestDesensitizeRemovesEverySecret(t *testing.T) {
	const s = "S3CR3T-LEAK"
	spec, err := ParseSpec([]byte(`
database: {url: 'postgres://u:`+s+`@h/db'}
accounts:
  a:
    prod: {api_key: `+s+`, api_secret: `+s+`, password: `+s+`, token: `+s+`, extra: {refresh_token: `+s+`}}
    test: {api_key: `+s+`}
    api_server: {pwd: `+s+`, pwd_hash: `+s+`}
    rpc_channels: [{name: n, type: telegram, token: `+s+`, chat_id: `+s+`, secret: `+s+`}]
venues: {binance: {api_token: `+s+`, proxy: 'http://u:`+s+`@p:1'}}
markets: {c: {venue: binance, type: linear, options: {api_key: `+s+`}}}
rpc_channels:
  w1: {type: wework, corp_id: `+s+`, corp_secret: `+s+`, agent_id: `+s+`}
  d1: {type: dingtalk, access_token: `+s+`, url: 'https://h/?access_token=`+s+`', proxy: 'http://u:`+s+`@p:1'}
mail: {host: h, username: u, password: `+s+`}
signal_push: {secret: `+s+`}
api_server: {jwt_secret_key: `+s+`, users: [{user: u, pwd: `+s+`, pwd_hash: `+s+`}]}
llm_models: {m: {api_type: openai, api_key: `+s+`}}
`), "d.yml", EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	data, derr := spec.View().Desensitize().DumpYaml()
	if derr != nil {
		t.Fatal(derr)
	}
	if strings.Contains(string(data), s) {
		t.Fatalf("snapshot leaks a secret:\n%s", data)
	}
	if spec.View().Accounts["a"].Prod.APIKey != s {
		t.Fatal("Desensitize must not modify the source config")
	}
}

// A placeholder that a later layer overrides needs no variable (config.yml placeholders, config.local.yml
// literals); one the merged result still takes from its layer is an error.
func TestEnvPlaceholderOverriddenByLaterLayerIsNotAnError(t *testing.T) {
	dir := t.TempDir()
	base := filepath.Join(dir, "config.yml")
	local := filepath.Join(dir, "config.local.yml")
	os.WriteFile(base, []byte("base_currency: '${BB_OVR_A}'\nleverage: '${BB_OVR_B}'\n"), 0o600)
	os.WriteFile(local, []byte("base_currency: USDT\n"), 0o600)
	_, err := ParseSpecFiles([]string{base, local}, false, EnvExpandAll())
	issues := IssuesOf(err)
	if len(issues) != 1 || issues[0].Field != "leverage" || issues[0].Code != CodeEnvVarMissing {
		t.Fatalf("want only the un-overridden leverage: %v", err)
	}
	if strings.Contains(err.Error(), "BB_OVR_A") {
		t.Fatalf("overridden placeholder reported: %v", err)
	}
}

func TestEnvTolerateMissingWarnsInsteadOfFailing(t *testing.T) {
	yml := []byte("accounts: {a: {prod: {api_key: '${BB_GONE_TOL}', api_secret: '${BB_GONE_TOL2}'}}}\n")
	if _, err := ParseSpec(yml, "e.yml", EnvExpandAll()); err == nil {
		t.Fatal("the strict policy must reject a missing variable")
	}
	spec, err := ParseSpec(yml, "e.yml", EnvExpandAll().TolerateMissing())
	if err != nil {
		t.Fatalf("a missing variable is only a warning here: %v", err)
	}
	if got := strings.Join(spec.Warnings(), "\n"); !strings.Contains(got, "BB_GONE_TOL") || !strings.Contains(got, "BB_GONE_TOL2") {
		t.Fatalf("the missing variables must be reported: %q", got)
	}
	// only a missing variable is tolerated; an invalid reference stays an error
	if _, err := ParseSpec([]byte("base_currency: ${BB-BAD}\n"), "e.yml", EnvExpandAll().TolerateMissing()); err == nil {
		t.Fatal("an invalid reference must stay an error")
	}
}
