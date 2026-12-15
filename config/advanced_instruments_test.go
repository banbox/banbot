package config

import (
	"strings"
	"testing"
)

// The instruments map of execution and of an account is keyed by SID; each entry holds the fields of one ledger
// instrument. The account matcher must not swallow it as another account section.
func TestAdvancedInstrumentsMap(t *testing.T) {
	entry := map[string]any{"id": "BTC/USDT:USDT", "valuation": "linear_perpetual", "quantity_step": "0.001", "money_scale": 8, "min_steps": 1}
	cases := []struct {
		name, path string
		fields     map[string]any
		wantErr    string
	}{
		{"execution int sid", "execution", map[string]any{"instruments": map[any]any{1: entry}}, ""},
		{"execution string sid", "execution", map[string]any{"instruments": map[string]any{"1": entry}}, ""},
		{"account int sid", "execution.accounts.user1", map[string]any{"instruments": map[int]any{7: entry}}, ""},
		{"root account sid", "accounts.user1", map[string]any{"instruments": map[string]any{"7": entry}}, ""},
		{"symbol key", "execution.accounts.user1", map[string]any{"instruments": map[string]any{"BTC": entry}}, "positive SID"},
		{"zero sid", "execution", map[string]any{"instruments": map[any]any{0: entry}}, "positive SID"},
		{"entry not a mapping", "execution", map[string]any{"instruments": map[any]any{1: "BTC"}}, "must be a mapping"},
		{"unknown entry field int sid", "execution.accounts.user1", map[string]any{"instruments": map[any]any{1: map[string]any{"id": "X", "bogus": 1}}}, "execution.accounts.user1.instruments.1.bogus: unknown advanced field"},
		{"bad decimal", "execution", map[string]any{"instruments": map[any]any{1: map[string]any{"id": "X", "price_tick": "abc"}}}, "price_tick must be a nonnegative decimal"},
		{"null entry field", "execution", map[string]any{"instruments": map[any]any{1: map[string]any{"id": nil}}}, "cannot be null"},
		{"nested account section still applies", "execution", map[string]any{"accounts": map[string]any{"user1": map[string]any{"margin_rate": "0.1", "bogus": 1}}}, "unknown advanced field"},
	}
	for _, tc := range cases {
		err := validateAdvanced(tc.path, tc.fields)
		switch {
		case tc.wantErr == "" && err != nil:
			t.Errorf("%s: %v", tc.name, err)
		case tc.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tc.wantErr)):
			t.Errorf("%s: error = %v, want %q", tc.name, err, tc.wantErr)
		}
	}
}

// The account section matches an account (execution.accounts.<name>, accounts.<name>) and nothing below it.
func TestAdvancedAccountMatcherIsExact(t *testing.T) {
	for path, want := range map[string]string{
		"execution.accounts.user1":                        "account",
		"accounts.user1":                                  "account",
		"execution.accounts.user1.instruments.5":          "instrument",
		"execution.instruments.5":                         "instrument",
		"accounts.user1.instruments.5":                    "instrument",
		"execution.accounts.user1.instruments":            "",
		"execution.accounts.user1.instruments.5.option":   "",
		"execution.accounts.user1.instruments.5.bond.x.y": "",
		"execution.accounts.user1.portfolio":              "portfolio",
	} {
		section, ok := advancedSectionOf(path)
		if !ok && want != "" || ok && section.Name != want {
			t.Errorf("%s matches section %q (%v), want %q", path, section.Name, ok, want)
		}
	}
}

// The generated schema renders the instruments of an account once, keyed by SID, with no recursion.
func TestSchemaInstrumentsBySID(t *testing.T) {
	schema := JSONSchema()
	exec := schema.Properties["execution"]
	if exec == nil {
		t.Fatal("no execution section")
	}
	ins := exec.Properties["instruments"]
	if ins == nil || ins.PropertyNames == nil || ins.PropertyNames.Pattern != "^[1-9][0-9]*$" {
		t.Fatalf("execution.instruments = %+v", ins)
	}
	entry := ins.AdditionalProperties
	if entry == nil || entry.Properties["quantity_step"] == nil || entry.Properties["valuation"] == nil {
		t.Fatalf("instrument entry schema = %+v", entry)
	}
	acct := exec.Properties["accounts"].AdditionalProperties
	if acct == nil || acct.Properties["instruments"] == nil || acct.Properties["instruments"].Properties != nil && acct.Properties["instruments"].Properties["accounts"] != nil {
		t.Fatalf("account schema recurses: %+v", acct)
	}
	if got := acct.Properties["instruments"].AdditionalProperties; got == nil || got.Properties["id"] == nil {
		t.Fatalf("account instruments entry = %+v", got)
	}
}

// The membership universe documented in the factor guide (mode members, group, exclude_groups) is reachable from
// YAML: the advanced section accepts what factor/inputs NormalizeRollingUniverseConfig accepts.
func TestAdvancedUniverseMembersKeysAreAccepted(t *testing.T) {
	for _, path := range []string{"run_policy[0].universe", "run_policy[0].portfolio.rolling_universe"} {
		for name, fields := range map[string]map[string]any{
			"members":           {"mode": "members", "group": "index:000300.SH", "exclude_groups": []any{"flag:risk_warning"}},
			"index_members":     {"mode": "index_members", "group": "index:000300.SH"},
			"ranked in a group": {"mode": "rolling_liquid_top", "top_n": 50, "lookback_days": 20, "group": "index:000300.SH"},
		} {
			if err := validateAdvanced(path, fields); err != nil {
				t.Errorf("%s %s: %v", path, name, err)
			}
		}
		if err := validateAdvanced(path, map[string]any{"mode": "members", "exclude_groups": "flag:x"}); err == nil {
			t.Errorf("%s: exclude_groups must be a list of strings", path)
		}
	}
}
