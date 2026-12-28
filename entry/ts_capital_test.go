package entry

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/dnum"
	"github.com/banbox/banbot/execution/ledger"
)

func tsPolicies(t *testing.T, yaml string) *config.Config {
	t.Helper()
	spec, err := config.LoadSpec(&config.LoadOptions{NoDefault: true, DataDir: t.TempDir(), ConfigData: `
env: dry_run
time_start: '20240101'
time_end: '20240102'
markets: {crypto: {venue: binance, type: linear}}
wallet_amounts: {USDT: 3000}
pairs: ['BTC/USDT:USDT']
accounts: {default: {}}
run_policy:
` + yaml}, false)
	if err != nil {
		t.Fatal(err)
	}
	return spec.View()
}

// RT6-003: several time-series strategies split the account capital; a single one is declared as before.
func TestTimeSeriesCapitalSplit(t *testing.T) {
	for _, c := range []struct {
		name      string
		yaml      string
		want      map[ledger.StrategyID]string
		defaulted bool
	}{
		{"one", "  - name: a\n", map[ledger.StrategyID]string{"a": "3000"}, false},
		{"one, weight without engine stays ignored", "  - {name: a, capital_weight: 0.5}\n", map[ledger.StrategyID]string{"a": "3000"}, false},
		{"one with engine and weight", "  - {name: a, engine: time_series, capital_weight: 0.5}\n", map[ledger.StrategyID]string{"a": "1500"}, false},
		{"two, no weights", "  - name: a\n  - name: b\n", map[ledger.StrategyID]string{"a": "1500", "b": "1500"}, true},
		{"three, no weights", "  - name: a\n  - name: b\n  - name: c\n", map[ledger.StrategyID]string{"a": "1000", "b": "1000", "c": "1000"}, true},
		{"weights summing to 1", "  - {name: a, capital_weight: 0.25}\n  - {name: b, capital_weight: 0.75}\n", map[ledger.StrategyID]string{"a": "750", "b": "2250"}, false},
		{"weights below 1", "  - {name: a, engine: time_series, capital_weight: 0.2}\n  - {name: b, engine: time_series, capital_weight: 0.3}\n", map[ledger.StrategyID]string{"a": "600", "b": "900"}, false},
		{"some weights", "  - {name: a, capital_weight: 0.5}\n  - name: b\n  - name: c\n", map[ledger.StrategyID]string{"a": "1500", "b": "750", "c": "750"}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, defaulted, err := timeSeriesCapital(tsPolicies(t, c.yaml), "default", 3000)
			if err != nil {
				t.Fatal(err)
			}
			if defaulted != c.defaulted || len(got) != len(c.want) {
				t.Fatalf("defaulted %v capital %v", defaulted, got)
			}
			total := dnum.Zero
			for id, want := range c.want {
				if got[id].String() != want {
					t.Errorf("%s = %s, want %s", id, got[id], want)
				}
				total = total.Add(got[id])
			}
			if total.GreaterThan(dnum.NewFromInt(3000)) {
				t.Errorf("declares %s of 3000", total)
			}
		})
	}
	// config refuses weights above 1 at load; the split refuses them as well
	u := tsPolicies(t, "  - {name: a, capital_weight: 0.5}\n  - {name: b, capital_weight: 0.5}\n")
	u.Policies[1].More["capital_weight"] = 0.7
	if _, _, err := timeSeriesCapital(u, "default", 3000); err == nil {
		t.Fatal("weights above 1 accepted")
	}
	// thirds of an amount that does not divide never add up to more than it
	got, _, err := timeSeriesCapital(tsPolicies(t, "  - name: a\n  - name: b\n  - name: c\n"), "default", 1000)
	if err != nil {
		t.Fatal(err)
	}
	if total := got["a"].Add(got["b"]).Add(got["c"]); total.GreaterThan(dnum.NewFromInt(1000)) {
		t.Fatalf("declares %s of 1000", total)
	}
}

// An upgrade changes no stored registration of a running account.
func TestDefaultSplitAgainstStoredRegistration(t *testing.T) {
	amounts := func(values map[ledger.StrategyID]int64) map[ledger.StrategyID]dnum.Dec {
		out := map[ledger.StrategyID]dnum.Dec{}
		for id, v := range values {
			out[id] = dnum.NewFromInt(v)
		}
		return out
	}
	registration := func(capital map[ledger.StrategyID]int64, defaultSplit bool) HubAccountConfig {
		c := HubAccountConfig{AccountCapital: dnum.NewFromInt(1000), Capital: amounts(capital), DefaultSplit: defaultSplit}
		c.Risk.StrategyGrossLimits = map[ledger.StrategyID]dnum.Dec{}
		return c
	}
	capitalChanges := func(registered, declared HubAccountConfig) (out []account.RegistrationChange) {
		for _, change := range diffRegistration(registered, declared, registrationBind).Changes {
			if change.Field == "capital" {
				out = append(out, change)
			}
		}
		return out
	}
	single := registration(map[ledger.StrategyID]int64{"a": 1000}, false)
	if got := capitalChanges(single, single); len(got) != 0 {
		t.Fatalf("single strategy changed: %+v", got)
	}
	// registered when each strategy got the whole capital (a large live account)
	legacy := registration(map[ledger.StrategyID]int64{"a": 1000, "b": 1000}, false)
	if got := capitalChanges(legacy, registration(map[ledger.StrategyID]int64{"a": 500, "b": 500}, true)); len(got) != 0 {
		t.Fatalf("legacy full-capital registration changed: %+v", got)
	}
	// configured weights are applied to it
	if got := capitalChanges(legacy, registration(map[ledger.StrategyID]int64{"a": 500, "b": 500}, false)); len(got) != 2 {
		t.Fatalf("configured weights ignored: %+v", got)
	}
	// a strategy joining a one-strategy account splits it
	got := capitalChanges(single, registration(map[ledger.StrategyID]int64{"a": 500, "b": 500}, true))
	if len(got) != 2 || got[0].Rule != RuleCapitalLowered || got[1].Rule != RuleStrategyAdded {
		t.Fatalf("joining: %+v", got)
	}
}
