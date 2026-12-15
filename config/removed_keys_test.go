package config

import (
	"strings"
	"testing"
)

// earlierRemovedKeys were removed before the dead-key sweep and have their own rejection text.
var earlierRemovedKeys = map[string]bool{"low_cost_action": true, "api_server.enforce_legacy_write_roles": true, "database.retention": true}

// removedKeyCases has one config fragment per entry of UpgradeRemovedKeys (the concrete path of a `*` entry names
// the map entry "m"). TestEveryRemovedKeyHasACase keeps it complete; `tool migrate-strategy` is tested on the same
// fragments (cli/tool).
var removedKeyCases = map[string]string{
	"low_cost_action":                       "low_cost_action: ignore\n",
	"api_server.enforce_legacy_write_roles": "api_server: {enable: false, enforce_legacy_write_roles: true}\n",
	"database.retention":                    "database: {url: 'postgres://u@h/db', retention: 30d}\n",
	"api_server.verbosity":                  "api_server: {enable: false, verbosity: info}\n",
	"bt_in_live":                            "bt_in_live: {cron: '0 0 * * * *'}\n",
	"kline_source":                          "kline_source: kline\n",
	"watch_jobs":                            "watch_jobs: {BTC: [1h]}\n",
	"account_pull_secs":                     "account_pull_secs: 30\n",
	"odbook_ttl":                            "odbook_ttl: 1000\n",
	"put_limit_secs":                        "put_limit_secs: 60\n",
	"margin_add_rate":                       "margin_add_rate: 0.5\n",
	"bt_legacy_wallet_price":                "bt_legacy_wallet_price: true\n",
	"llm_models.m.timeout_rate":             "llm_models: {m: {name: x, timeout_rate: 1}}\n",
	"llm_models.m.prompt_price":             "llm_models: {m: {name: x, prompt_price: 1}}\n",
	"llm_models.m.completion_price":         "llm_models: {m: {name: x, completion_price: 1}}\n",
	"llm_models.m.cache_price":              "llm_models: {m: {name: x, cache_price: 1}}\n",
}

func TestEveryRemovedKeyHasACase(t *testing.T) {
	covered := map[string]bool{}
	for key := range removedKeyCases {
		segs := strings.Split(key, ".")
		for path := range UpgradeRemovedKeys {
			ps := strings.Split(path, ".")
			if len(ps) != len(segs) {
				continue
			}
			match := true
			for i := range ps {
				if ps[i] != "*" && ps[i] != segs[i] {
					match = false
				}
			}
			covered[path] = covered[path] || match
		}
	}
	for path := range UpgradeRemovedKeys {
		if !covered[path] {
			t.Errorf("UpgradeRemovedKeys lists %s but removedKeyCases has no fragment for it", path)
		}
	}
	for key := range removedKeyCases {
		found := false
		for path := range UpgradeRemovedKeys {
			ps := strings.Split(path, ".")
			segs := strings.Split(key, ".")
			if len(ps) == len(segs) {
				ok := true
				for i := range ps {
					ok = ok && (ps[i] == "*" || ps[i] == segs[i])
				}
				found = found || ok
			}
		}
		if !found {
			t.Errorf("removedKeyCases has %s that UpgradeRemovedKeys does not list", key)
		}
	}
}

// Keys that no code read are not part of the schema: the strict load rejects them as unknown, a stored
// snapshot still loads (with a warning), and `tool config-upgrade` removes them with a reason.
func TestRemovedDeadKeysAreRejectedAndUpgraded(t *testing.T) {
	const head = "time_start: '20240101'\ntime_end: '20240201'\n"
	for key, body := range removedKeyCases {
		t.Run(key, func(t *testing.T) {
			if !earlierRemovedKeys[key] {
				// keys removed in earlier releases are rejected with their own message (see raw.go)
				if _, err := LoadSpec(&LoadOptions{NoDefault: true, ConfigData: head + body}, false); err == nil || !strings.Contains(err.Error(), "is not a configuration key") {
					t.Fatalf("the strict load must reject %s as an unknown key, got %v", key, err)
				}
				spec, warnings, err := ParseStored([]byte(head+body), "old.yml", EnvExpandAll())
				if err != nil || spec == nil {
					t.Fatalf("a stored snapshot with %s must still load: %v", key, err)
				}
				if !strings.Contains(strings.Join(warnings, "\n"), "is not a configuration key") {
					t.Fatalf("no warning for %s: %v", key, warnings)
				}
			}
			out, report, upErr := UpgradeConfig([]byte(head+body), EnvExpandAll())
			if upErr != nil {
				t.Fatal(upErr)
			}
			if strings.Contains(string(out), key[strings.LastIndex(key, ".")+1:]) {
				t.Fatalf("the upgrade left %s in place:\n%s", key, out)
			}
			var listed bool
			for _, removed := range report.Removed {
				listed = listed || removed.Key == key
			}
			if !listed {
				t.Fatalf("the upgrade report does not list %s: %+v", key, report.Removed)
			}
		})
	}
}
