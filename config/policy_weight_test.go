package config_test

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/banbox/banbot/config"
)

const weightBase = `
env: dry_run
time_start: '20240101'
time_end: '20240102'
markets: {crypto: {venue: binance, type: linear}}
wallet_amounts: {USDT: 3000}
pairs: ['BTC/USDT:USDT']
accounts: {default: {}}
run_policy:
`

func loadPolicies(t *testing.T, policies string) (*config.Spec, error) {
	t.Helper()
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: weightBase + policies}, false)
	if err != nil {
		return nil, err
	}
	return spec, nil
}

// RT7-001: a loaded policy can be written out again, whatever engine keys it holds without `engine`.
func TestPolicyKeysWithoutEngineRoundTrip(t *testing.T) {
	for _, policies := range []string{
		"  - {name: a, capital_weight: 0.5}\n  - {name: b, capital_weight: 0.3}\n",
		"  - {name: a, capital_weight: 0.5}\n",
		"  - {name: a, id: x, account: y, factor: z}\n",
		"  - {name: a, engine: '', capital_weight: 0.5}\n  - name: b\n",
	} {
		spec, err := loadPolicies(t, policies)
		if err != nil {
			t.Fatalf("%s: %v", policies, err)
		}
		raw, merr := yaml.Marshal(spec.View())
		if merr != nil {
			t.Fatalf("%s: marshal config: %v", policies, merr)
		}
		if _, merr = yaml.Marshal(spec); merr != nil {
			t.Fatalf("%s: marshal spec: %v", policies, merr)
		}
		if strings.Contains(policies, "capital_weight") && !strings.Contains(string(raw), "capital_weight: 0.5") {
			t.Fatalf("%s: weight lost:\n%s", policies, raw)
		}
	}
}

// RT7-002: the capital rules refuse at load what a start would refuse.
func TestCapitalWeightRulesAtLoad(t *testing.T) {
	for _, c := range []struct{ name, policies, code string }{
		{"two weighted", "  - {name: a, capital_weight: 0.5}\n  - {name: b, capital_weight: 0.3}\n", ""},
		{"three, partly weighted", "  - {name: a, capital_weight: 0.5}\n  - name: b\n  - name: c\n", ""},
		{"sum one", "  - {name: a, capital_weight: 0.5}\n  - {name: b, capital_weight: 0.5}\n", ""},
		{"single versionless ignored", "  - {name: a, capital_weight: 0}\n", ""},
		{"sum above one", "  - {name: a, capital_weight: 0.7}\n  - {name: b, capital_weight: 0.6}\n", config.CodeCapitalWeightSum},
		{"nothing left for the rest", "  - {name: a, capital_weight: 1}\n  - name: b\n", config.CodeCapitalWeightSum},
		{"negative", "  - {name: a, capital_weight: -0.1}\n  - name: b\n", config.CodeCapitalWeightInvalid},
		{"not a number", "  - {name: a, capital_weight: half}\n  - name: b\n", config.CodeCapitalWeightInvalid},
		{"zero on all", "  - {name: a, capital_weight: 0}\n  - {name: b, capital_weight: 0}\n", config.CodeCapitalWeightInvalid},
		{"zero with engine", "  - {name: a, engine: time_series, capital_weight: 0}\n", config.CodeCapitalWeightInvalid},
		{"engine, partly weighted", "  - {name: a, engine: time_series, capital_weight: 0.5}\n  - {name: b, engine: time_series}\n", config.CodeCapitalWeightMissing},
		{"engine and versionless weighted", "  - {name: a, engine: time_series, capital_weight: 0.5}\n  - {name: b, capital_weight: 0.3}\n", ""},
		{"engine and versionless above one", "  - {name: a, engine: time_series, capital_weight: 0.8}\n  - {name: b, capital_weight: 0.3}\n", config.CodeCapitalWeightSum},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, err := loadPolicies(t, c.policies)
			if c.code == "" {
				if err != nil {
					t.Fatal(err)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "capital_weight") {
				t.Fatalf("got %v, want %s", err, c.code)
			}
		})
	}
}
