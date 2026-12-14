package config

import (
	"fmt"
	"maps"
	"slices"
	"strings"
)

// ts_facade is a removed key: it stays in the allowed list only so that
// validateAdvanced can reject it with an explicit message instead of the generic
// unknown-field error.

func factorFields(fields map[string]any) map[string]any {
	if fields["engine"] != EngineFactor {
		return nil
	}
	result := make(map[string]any)
	for _, key := range factorPolicyKeys {
		if value, exists := fields[key]; exists {
			result[key] = value
		}
	}
	return result
}

// Normalize each layer before merging and recording origins. Old v0.6 aliases
// are accepted at this boundary; all consumers and exports use shallow paths.
func normalizeConfigLayer(layer map[string]any, marked bool) ([]string, error) {
	delete(layer, "config_version")
	// v0.5's published template used pwd: 123. Preserve that spelling on disk
	// while decoding the password as text, without weakening other field types.
	if server, ok := layer["api_server"].(map[string]any); ok {
		users, _ := server["users"].([]any)
		for _, raw := range users {
			user, _ := raw.(map[string]any)
			normalizePassword(user)
		}
	}
	if accounts, ok := layer["accounts"].(map[string]any); ok {
		for _, raw := range accounts {
			account, _ := raw.(map[string]any)
			server, _ := account["api_server"].(map[string]any)
			normalizePassword(server)
		}
	}
	if err := normalizeMarketLayer(layer); err != nil {
		return nil, err
	}
	var aliases []string
	if execution, ok := layer["execution"].(map[string]any); ok {
		if raw, exists := execution["accounts"]; exists {
			overrides, ok := raw.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("execution.accounts must be a mapping")
			}
			accounts, ok := layer["accounts"].(map[string]any)
			if layer["accounts"] != nil && !ok {
				return nil, fmt.Errorf("accounts must be a mapping")
			}
			if accounts == nil {
				accounts = make(map[string]any)
			}
			for name, rawFields := range overrides {
				fields, ok := rawFields.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("execution.accounts.%s must be a mapping", name)
				}
				if err := validateAdvanced("execution.accounts."+name, fields); err != nil {
					return nil, err
				}
				account, _ := accounts[name].(map[string]any)
				if existing, exists := accounts[name]; exists && existing != nil && account == nil {
					return nil, fmt.Errorf("accounts.%s must be a mapping", name)
				}
				if account == nil {
					account = make(map[string]any)
				}
				for _, key := range slices.Sorted(maps.Keys(fields)) {
					value := fields[key]
					if _, exists := account[key]; exists {
						return nil, fmt.Errorf("accounts.%s.%s is also set in execution.accounts", name, key)
					}
					account[key] = value
				}
				accounts[name] = account
				aliases = append(aliases, name)
			}
			layer["accounts"] = accounts
			delete(execution, "accounts")
		}
	}
	policies, _ := layer["run_policy"].([]any)
	for i, raw := range policies {
		policy, ok := raw.(map[string]any)
		if !ok {
			continue // validateV2Fields reports the malformed list entry.
		}
		if err := checkPolicyEngine(i, policy); err != nil {
			return nil, err
		}
		if marked {
			if _, exists := policy["engine"]; !exists {
				policy["engine"] = EngineTimeSeries
			}
			if !hasPolicyEngine(policy) {
				return nil, NewIssue(CodePolicyEngine, fmt.Sprintf("run_policy[%d].engine", i), "run_policy[%d]: a versioned configuration needs a known engine (%s), got %q", i, strings.Join(KnownEngines(), ", "), policy["engine"])
			}
		}
		if policy["engine"] == EngineFactor {
			if _, exists := policy["config"]; exists {
				return nil, fmt.Errorf("run_policy[%d].config: unknown advanced field", i)
			}
			if raw, exists := policy["factor"]; exists {
				fields, ok := raw.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("run_policy[%d].factor must be a mapping", i)
				}
				if err := validateAdvanced(fmt.Sprintf("run_policy[%d]", i), fields); err != nil {
					return nil, err
				}
				for _, key := range slices.Sorted(maps.Keys(fields)) {
					value := fields[key]
					if _, exists := policy[key]; exists {
						return nil, fmt.Errorf("run_policy[%d].%s is also set in factor", i, key)
					}
					policy[key] = value
				}
				delete(policy, "factor")
			}
		}
	}
	return aliases, nil
}

func normalizePassword(fields map[string]any) {
	switch fields["pwd"].(type) {
	case int, int64, uint64:
		fields["pwd"] = fmt.Sprint(fields["pwd"])
	}
}

// removedRootKeys are the single-venue keys the `markets` section replaced. A configuration that still carries
// one is rejected with the key to use instead.
var removedRootKeys = map[string]string{
	"exchange":       "declare venues under `markets` (e.g. `markets: {crypto: {venue: binance, type: linear}}`) and their options under `venues.<id>`",
	"market_type":    "set `type` on the market entry under `markets`",
	"contract_type":  "set `kind` (perp / future / option) on the market entry under `markets`",
	"extra_markets":  "declare one entry per market under `markets`",
	"stake_currency": "set `base_currency`, and `quote` on the market entry under `markets`",
	// the minimum order size comes from the instrument rule set; nothing reads this key
	"low_cost_action": "remove it, the minimum order size comes from the instrument rule set",
}

var marketListKeys = []string{"asset", "kind", "quote", "settle"}

// normalizeMarketLayer rejects the removed single-venue keys and lets the list-valued market and policy fields
// be written as one scalar (`quote: USDT`, `markets: crypto`).
func normalizeMarketLayer(layer map[string]any) error {
	// sorted, so a configuration with several removed keys always reports the same one
	for _, key := range slices.Sorted(maps.Keys(removedRootKeys)) {
		if _, exists := layer[key]; exists {
			return fmt.Errorf("`%s` is no longer a configuration key: %s", key, removedRootKeys[key])
		}
	}
	if raw, exists := layer["markets"]; exists && raw != nil {
		markets, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("markets must be a mapping of label to market")
		}
		for _, label := range slices.Sorted(maps.Keys(markets)) {
			value := markets[label]
			if value == nil {
				continue
			}
			market, ok := value.(map[string]any)
			if !ok {
				return fmt.Errorf("markets.%s must be a mapping", label)
			}
			// a misspelt key (`brokr: x`) must not silently turn a live market into a research-only one: the
			// decoder rejects every key the MarketConfig / MarketRules tags do not declare
			for _, key := range marketListKeys {
				if text, ok := market[key].(string); ok {
					market[key] = []any{text}
				}
			}
		}
	}
	if accounts, ok := layer["accounts"].(map[string]any); ok {
		// sorted, so the same problem is reported on every run
		for _, name := range slices.Sorted(maps.Keys(accounts)) {
			account, _ := accounts[name].(map[string]any)
			for _, key := range slices.Sorted(maps.Keys(account)) {
				value := account[key]
				if key == "prod" || key == "test" {
					if err := normalizeCredentialLayer("accounts."+name+"."+key, value); err != nil {
						return err
					}
					continue
				}
				// the removed shape nested credentials under the venue name: accounts.<name>.<venue>.{prod,test}
				if nested, ok := value.(map[string]any); ok {
					if _, hasKey := nested["api_key"]; hasKey {
						return fmt.Errorf("accounts.%s.%s: credentials are no longer nested under the venue name; write `venue: %s` with `prod`/`test` beside it", name, key, key)
					}
					if _, hasProd := nested["prod"]; hasProd {
						return fmt.Errorf("accounts.%s.%s: credentials are no longer nested under the venue name; write `venue: %s` with `prod`/`test` beside it", name, key, key)
					}
					if _, hasTest := nested["test"]; hasTest {
						return fmt.Errorf("accounts.%s.%s: credentials are no longer nested under the venue name; write `venue: %s` with `prod`/`test` beside it", name, key, key)
					}
				}
			}
		}
	}
	if policies, ok := layer["run_policy"].([]any); ok {
		for _, raw := range policies {
			if policy, ok := raw.(map[string]any); ok {
				if text, ok := policy["markets"].(string); ok {
					policy["markets"] = []any{text}
				}
			}
		}
	}
	return nil
}

// sanitizeStoredLayer drops what a current build refuses from a stored snapshot layer and reports each drop:
// the removed single-venue root keys, credentials nested under a venue name, and unknown credential keys.
func sanitizeStoredLayer(layer map[string]any, source string, warnings *[]string) {
	warn := func(format string, args ...any) {
		*warnings = append(*warnings, source+": "+fmt.Sprintf(format, args...))
	}
	for _, key := range slices.Sorted(maps.Keys(removedRootKeys)) {
		if _, exists := layer[key]; exists {
			warn("`%s` is no longer a configuration key: %s", key, removedRootKeys[key])
			delete(layer, key)
		}
	}
	accounts, _ := layer["accounts"].(map[string]any)
	for _, name := range slices.Sorted(maps.Keys(accounts)) {
		account, _ := accounts[name].(map[string]any)
		for _, key := range slices.Sorted(maps.Keys(account)) {
			value := account[key]
			if key == "prod" || key == "test" {
				block, ok := value.(map[string]any)
				if !ok {
					continue
				}
				for _, item := range slices.Sorted(maps.Keys(block)) {
					if !slices.Contains(credentialKeys, item) {
						warn("accounts.%s.%s.%s is not a credential key", name, key, item)
						delete(block, item)
					}
				}
				continue
			}
			if nested, ok := value.(map[string]any); ok {
				_, a := nested["api_key"]
				_, b := nested["prod"]
				_, c := nested["test"]
				if a || b || c {
					warn("accounts.%s.%s: credentials are no longer nested under the venue name", name, key)
					delete(account, key)
				}
			}
		}
	}
}
