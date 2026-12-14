package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// A snapshot stored by an older build: a removed single-venue key, an unknown root key, an unknown nested key,
// credentials nested under the venue name, an unknown credential key and a value an enum no longer accepts.
const storedLegacyYAML = `
env: backtest
exchange: {name: binance}
bogus_knob: 1
database: {urll: x, max_pool_size: 3}
timerange: 20240101-20240201
accounts:
  main:
    binance: {prod: {api_key: k, api_secret: s}}
    prod: {api_key: k, api_ky: typo}
run_policy:
  - {name: Demo, stake_rate: 2}
`

func TestStoredSnapshotsParseWithWarnings(t *testing.T) {
	spec, warnings, err := ParseStored([]byte(storedLegacyYAML), "stored.yml", EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	joined := strings.Join(warnings, "\n")
	for _, want := range []string{"`exchange` is no longer a configuration key", "bogus_knob is not a configuration key",
		"database.urll is not a configuration key", "credentials are no longer nested", "api_ky is not a credential key", "env must be one of"} {
		if !strings.Contains(joined, want) {
			t.Errorf("warnings miss %q:\n%s", want, joined)
		}
	}
	if len(spec.Warnings()) != len(warnings) || spec.View().Policies[0].StakeRate != 2 || spec.View().Database.MaxPoolSize != 3 {
		t.Fatalf("the readable part of the snapshot was lost: %+v", spec.View())
	}
}

func TestStoredSnapshotsKeepFailingOnBrokenStructure(t *testing.T) {
	for _, bad := range []string{"run_policy: [{name: A}, {name: B, id: x, engine: factor}]\naccounts: {a: {}}\n", ": [\n"} {
		if _, _, err := ParseStored([]byte(bad), "bad.yml", EnvExpandAll()); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}

// Anything that runs or re-runs a configuration is strict and names every key that needs changing.
func TestRerunOfAStoredSnapshotIsStrictAndListsEveryKey(t *testing.T) {
	_, err := ParseSpec([]byte("bogus_knob: 1\ndatabase: {urll: x}\nrun_policy: [{name: Demo}]\n"), "stored.yml", EnvExpandAll())
	if err == nil {
		t.Fatal("strict parse accepted a stored snapshot with unknown keys")
	}
	for _, key := range []string{"bogus_knob", "database.urll"} {
		if !strings.Contains(err.Error(), key) {
			t.Errorf("strict error does not name %s: %v", key, err)
		}
	}
	if _, err := ParseSpec([]byte(storedLegacyYAML), "stored.yml", EnvExpandAll()); err == nil || !strings.Contains(err.Error(), "exchange") {
		t.Errorf("strict error does not name the removed key: %v", err)
	}
	path := filepath.Join(t.TempDir(), "config.yml")
	if werr := os.WriteFile(path, []byte(storedLegacyYAML), 0o600); werr != nil {
		t.Fatal(werr)
	}
	if _, lerr := LoadSpec(&LoadOptions{Configs: ArrString{path}, NoDefault: true}, false); lerr == nil {
		t.Fatal("LoadSpec (the run path) accepted it")
	}
	spec, warnings, lerr := LoadStored(&LoadOptions{Configs: ArrString{path}, NoDefault: true})
	if lerr != nil || len(warnings) == 0 || spec == nil {
		t.Fatalf("LoadStored: %v %v", warnings, lerr)
	}
}
