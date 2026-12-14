package config

import (
	"encoding/json"
	"regexp"
	"strings"
	"testing"

	"github.com/banbox/banexg/errs"
)

const envLeak = "Zq9-leak-Xv7" // a value read from the environment that no message may echo

// envShapes are configurations whose ${LEAK} lands in a field of a different validation rule: enum, type,
// range, time, key, policy and credential shapes.
var envShapes = map[string]string{
	"enum env":                 "env: ${LEAK}\n",
	"enum margin_mode":         "margin_mode: ${LEAK}\n",
	"enum base_currency":       "base_currency: ${LEAK}\n",
	"type int":                 "leverage: ${LEAK}\n",
	"type int quoted":          "leverage: '${LEAK}'\n",
	"type bool":                "bt_strict: ${LEAK}\n",
	"type pool":                "database: {max_pool_size: ${LEAK}}\n",
	"type float":               "stake_amount: ${LEAK}\n",
	"time range":               "timerange: ${LEAK}\n",
	"time start":               "time_start: ${LEAK}\ntime_end: ${LEAK}\n",
	"market venue":             "markets: {m: {venue: ${LEAK}, type: linear}}\n",
	"market type":              "markets: {m: {venue: binance, type: ${LEAK}}}\n",
	"market profile":           "markets: {m: {venue: binance, type: linear, profile: ${LEAK}}}\n",
	"market adjust":            "markets: {m: {venue: binance, type: linear, adjust: ${LEAK}}}\n",
	"market filter":            "markets: {m: {venue: binance, type: linear, filter: ${LEAK}}}\n",
	"market unknown option":    "markets: {m: {venue: binance, type: linear, ${LEAK}: 1}}\n",
	"policy engine":            "run_policy: [{name: x, engine: ${LEAK}}]\n",
	"policy name":              "run_policy: [{name: '${LEAK}', engine: time_series, run_timeframes: ['1m']}]\n",
	"policy weight":            "run_policy: [{name: x, capital_weight: ${LEAK}}]\n",
	"policy timeframes":        "run_policy: [{name: x, run_timeframes: ['${LEAK}']}]\n",
	"policy params":            "run_policy: [{name: x, params: {a: ${LEAK}}, pairs: ['${LEAK}']}]\n",
	"pairs":                    "pairs: ['${LEAK}']\n",
	"account venue":            "accounts: {a: {venue: ${LEAK}}}\n",
	"account key":              "accounts: {a: {prod: {api_key: ${LEAK}, api_secret: ${LEAK}}}}\n",
	"account alias":            "execution: {accounts: {a: ${LEAK}}}\n",
	"unknown value":            "something_unknown: ${LEAK}\n",
	"advanced":                 "wallet_amounts: {${LEAK}: ${LEAK}}\n",
	"timezone":                 "timezone: ${LEAK}\n",
	"webhook":                  "rpc_channels: {wx: {type: webhook, url: '${LEAK}/x', secret: ${LEAK}}}\n",
	"llm":                      "llm_models: {m: {base: ${LEAK}, api_key: ${LEAK}}}\n",
	"with market: type":        "markets: {m: {venue: binance, type: '${LEAK}', profile: crypto}}\n",
	"with market: adjust":      "markets: {m: {venue: binance, type: linear, profile: crypto, adjust: '${LEAK}'}}\n",
	"with market: margin":      "markets: {m: {venue: binance, type: linear, profile: crypto, margin_mode: '${LEAK}'}}\n",
	"with market: currency":    "base_currency: '${LEAK}'\nmarkets: {m: {venue: binance, type: linear, profile: crypto}}\n",
	"with market: margin root": "margin_mode: '${LEAK}'\nmarkets: {m: {venue: binance, type: linear, profile: crypto}}\n",
	"with market: account":     "accounts: {a: {venue: '${LEAK}'}}\nmarkets: {m: {venue: binance, type: linear, profile: crypto}}\n",
	"with market: venues":      "venues: {'${LEAK}': {}}\nmarkets: {m: {venue: binance, type: linear, profile: crypto}}\n",
	"with market: roll":        "markets: {m: {venue: binance, type: linear, profile: crypto, roll: {rule: '${LEAK}'}}}\n",
	"with market: universe":    "markets: {m: {venue: binance, type: linear, profile: crypto, universe: '${LEAK}'}}\n",
	"with market: policy":      "markets: {m: {venue: binance, type: linear, profile: crypto}}\nrun_policy: [{name: x, market: '${LEAK}', run_timeframes: ['${LEAK}']}]\n",
	"mixed text":               "base_currency: 'a-${LEAK}-b'\nleverage: 'x${LEAK}'\n",
}

// flowSafe quotes the references written bare inside flow collections, where "${" would end the mapping.
var flowRef = regexp.MustCompile(`([{,\[:] ?)\$\{LEAK\}`)

func flowSafe(doc string) string {
	out := make([]string, 0)
	for _, line := range strings.Split(doc, "\n") {
		if strings.ContainsAny(strings.ReplaceAll(line, "${", ""), "{[") {
			line = flowRef.ReplaceAllStringFunc(line, func(m string) string {
				return strings.TrimSuffix(m, "${LEAK}") + "'${LEAK}'"
			})
		}
		out = append(out, line)
	}
	return strings.Join(out, "\n")
}

func assertNoLeak(t *testing.T, what string, parts ...string) {
	t.Helper()
	for _, p := range parts {
		if strings.Contains(p, envLeak) {
			t.Errorf("%s echoes an expanded environment value: %s", what, p)
		}
	}
}

func issueText(t *testing.T, err *errs.Error) string {
	t.Helper()
	if err == nil {
		return ""
	}
	out := err.Error() + " " + err.Short() + " " + err.Message()
	raw, jerr := json.Marshal(IssuesOf(err))
	if jerr != nil {
		t.Fatal(jerr)
	}
	return out + " " + string(raw)
}

func TestEnvValueNeverEchoedByMessages(t *testing.T) {
	t.Setenv("LEAK", envLeak)
	failed := 0
	for name, doc := range envShapes {
		doc = flowSafe(doc)
		t.Run(name, func(t *testing.T) {
			policy := EnvExpandAll()
			// strict parse
			spec, err := ParseSpec([]byte(doc), "e.yml", policy)
			if err != nil {
				failed++
			}
			assertNoLeak(t, "ParseSpec error", issueText(t, err))
			if spec != nil {
				assertNoLeak(t, "Spec warnings", spec.Warnings()...)
				// the way validate-config reports the runtime rules: scrubbed with the spec's secrets
				nerr := spec.View().Clone().NormalizeRuntime()
				assertNoLeak(t, "NormalizeRuntime error", issueText(t, nerr))
				if nerr != nil {
					for _, issue := range IssueOf(nerr, CodeConfigInvalid, spec.SecretValues()) {
						assertNoLeak(t, "NormalizeRuntime issue", issue.Message)
					}
				}
				_, ferr := spec.ForRuntime()
				assertNoLeak(t, "ForRuntime error", issueText(t, ferr))
			}
			// lenient parse of a stored snapshot
			stored, warnings, serr := ParseStored([]byte(doc), "e.yml", policy)
			assertNoLeak(t, "ParseStored error", issueText(t, serr))
			assertNoLeak(t, "ParseStored warnings", warnings...)
			if stored != nil {
				assertNoLeak(t, "stored Spec warnings", stored.Warnings()...)
			}
			// the host allowlist form leaks nothing either
			_, aerr := ParseSpec([]byte(doc), "e.yml", EnvAllow("LEAK"))
			assertNoLeak(t, "allowlisted ParseSpec error", issueText(t, aerr))
			// the upgrade report
			out, report, uerr := UpgradeConfig([]byte(doc), policy)
			if uerr != nil {
				assertNoLeak(t, "UpgradeConfig error", uerr.Error())
			}
			if report != nil {
				raw, _ := json.Marshal(report)
				assertNoLeak(t, "upgrade report", string(raw))
			}
			_ = out
		})
	}
	if failed == 0 {
		t.Fatal("no shape failed validation; the test does not exercise the error paths")
	}
}

func TestEnvDisabledNeverReadsEnvironment(t *testing.T) {
	t.Setenv("LEAK", envLeak)
	for name, doc := range envShapes {
		doc = flowSafe(doc)
		t.Run(name, func(t *testing.T) {
			spec, err := ParseSpec([]byte(doc), "e.yml", EnvDisabled())
			if err == nil && spec != nil {
				raw, _ := spec.EffectiveYAML(false)
				assertNoLeak(t, "effective YAML", string(raw))
			}
			assertNoLeak(t, "ParseSpec error", issueText(t, err))
			if !strings.Contains(doc, "'${LEAK}/x'") && !strings.Contains(name, "unknown") {
				found := false
				for _, issue := range IssuesOf(err) {
					found = found || issue.Code == CodeEnvExpandDisabled
				}
				if !found && name != "market unknown option" && name != "account alias" && name != "with market: venues" { // keys are never expanded; a structure error comes first
					t.Errorf("want env_expand_disabled, got %v", err)
				}
			}
			_, _, serr := ParseStored([]byte(doc), "e.yml", EnvDisabled())
			assertNoLeak(t, "ParseStored error", issueText(t, serr))
			// UpgradeConfig must not read the environment for its validity check
			_, report, _ := UpgradeConfig([]byte(doc), EnvDisabled())
			raw, _ := json.Marshal(report)
			assertNoLeak(t, "upgrade report", string(raw))
		})
	}
}

func TestEnvPolicies(t *testing.T) {
	t.Setenv("ALLOWED_VAR", "usdt")
	t.Setenv("DENIED_VAR", envLeak)
	doc := []byte("base_currency: ${ALLOWED_VAR}\nmargin_mode: ${DENIED_VAR:-cross}\n")
	if spec, err := ParseSpec(doc, "e.yml", EnvAllow("ALLOWED_VAR")); err != nil || spec.View().BaseCurrency != "usdt" {
		t.Fatalf("allowlist: %v", err)
	} else if spec.View().MarginMode != "cross" {
		t.Fatalf("a name outside the allowlist takes its default, got %q", spec.View().MarginMode)
	}
	if _, err := ParseSpec([]byte("base_currency: ${DENIED_VAR}\n"), "e.yml", EnvAllow("ALLOWED_VAR")); err == nil ||
		IssuesOf(err)[0].Code != CodeEnvVarMissing {
		t.Fatalf("a name outside the allowlist is unset: %v", err)
	}
	called := ""
	lookup := EnvLookup(func(name string) (string, bool) { called = name; return "eur", true })
	if spec, err := ParseSpec([]byte("base_currency: ${ANY_NAME}\n"), "e.yml", lookup); err != nil || spec.View().BaseCurrency != "eur" || called != "ANY_NAME" {
		t.Fatalf("lookup: %v %q", err, called)
	}
	// the zero value of the options type never reads the environment
	var zero EnvPolicy
	if _, err := ParseSpec(doc, "e.yml", zero); err == nil || IssuesOf(err)[0].Code != CodeEnvExpandDisabled {
		t.Fatalf("zero policy: %v", err)
	}
	// an escaped literal needs no expansion and still works when disabled
	spec, err := ParseSpec([]byte("base_currency: usdt\naccounts: {a: {prod: {api_key: 'k$${X}'}}}\n"), "e.yml", zero)
	if err != nil || spec.View().Accounts["a"].Prod.APIKey != "k${X}" {
		t.Fatalf("escape under disabled policy: %v", err)
	}
	// a loader built without a policy cannot expand either
	if _, err := LoadSpec(&LoadOptions{NoDefault: true, ConfigData: string(doc)}, false); err == nil || IssuesOf(err)[0].Code != CodeEnvExpandDisabled {
		t.Fatalf("LoadOptions zero value: %v", err)
	}
	if _, err := LoadSpec(&LoadOptions{NoDefault: true, ConfigData: string(doc) + "time_start: '2024-01-01'\n", Env: EnvExpandAll()}, false); err != nil {
		t.Fatalf("LoadOptions with EnvExpandAll: %v", err)
	}
}

// A literal ${...} that reaches a resolved value (an escape in the source, or text a user typed) must survive a
// write and re-load, or the artifact would read the environment of whichever process loads it next.
func TestResolvedDocumentsDoNotReexpand(t *testing.T) {
	t.Setenv("LEAK", envLeak)
	spec, err := ParseSpec([]byte("accounts: {a: {prod: {api_key: 'x$${LEAK}y', api_secret: '$$${LEAK}'}}}\n"), "e.yml", EnvDisabled())
	if err != nil {
		t.Fatal(err)
	}
	if got := spec.View().Accounts["a"].Prod; got.APIKey != "x${LEAK}y" || got.APISecret != "$${LEAK}" {
		t.Fatalf("parsed %q %q", got.APIKey, got.APISecret)
	}
	raw, err2 := spec.EffectiveYAML(false)
	if err2 != nil {
		t.Fatal(err2)
	}
	again, err := ParseSpec(raw, "e.yml", EnvExpandAll())
	if err != nil {
		t.Fatalf("reload: %v\n%s", err, raw)
	}
	if got := again.View().Accounts["a"].Prod; got.APIKey != "x${LEAK}y" || got.APISecret != "$${LEAK}" {
		t.Fatalf("reloaded %q %q\n%s", got.APIKey, got.APISecret, raw)
	}
	assertNoLeak(t, "effective YAML", string(raw))
}

func TestUpgradeConfigIgnoresHostEnvironmentWhenDisabled(t *testing.T) {
	t.Setenv("LEAK", envLeak)
	legacy := []byte("exchange:\n  name: binance\n  items:\n    - name: ${LEAK}\nmarket: ${LEAK}\n")
	_, report, err := UpgradeConfig(legacy, EnvDisabled())
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(report)
	assertNoLeak(t, "report", string(raw))
}
