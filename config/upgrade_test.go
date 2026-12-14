package config

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const upgradeLegacyDir = "testdata/upgrade/legacy"

func upgradeGolden(t *testing.T, path string, got []byte) {
	t.Helper()
	if os.Getenv("UPDATE_UPGRADE_GOLDEN") == "1" {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("%v (UPDATE_UPGRADE_GOLDEN=1 go test ./config -run TestUpgrade creates it)", err)
	}
	if !bytes.Equal(want, got) {
		t.Errorf("%s differs:\n--- want\n%s\n--- got\n%s", path, want, got)
	}
}

// Every real old configuration (doc/config.yml of past tags, configs of the bansite corpus) upgrades to a
// configuration the strict loader accepts; the upgrade is idempotent and matches the golden files.
func TestUpgradeRealConfigs(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join(upgradeLegacyDir, "*.yml"))
	fragments, _ := filepath.Glob(filepath.Join(upgradeLegacyDir, "fragments", "*.yml"))
	files = append(files, fragments...)
	if len(files) < 20 {
		t.Fatalf("expected the legacy corpus, found %d files", len(files))
	}
	for _, file := range files {
		name := strings.TrimSuffix(filepath.Base(file), ".yml")
		t.Run(name, func(t *testing.T) {
			legacy, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			out, report, err := UpgradeConfig(legacy, EnvExpandAll())
			if err != nil {
				t.Fatal(err)
			}
			isFragment := strings.Contains(file, "fragments")
			if isFragment {
				// An overlay fragment (no exchange or stake currency: old builds only ran it merged onto a base
				// configuration) cannot become a standalone valid configuration; the report must say what is missing.
				if report.Valid || len(report.Review) == 0 {
					t.Fatalf("fragment reported valid or without review: %+v", report)
				}
			} else if !report.Valid {
				t.Fatalf("upgraded config does not load: %+v\n%s", report.Review, out)
			}
			again, report2, err := UpgradeConfig(out, EnvExpandAll())
			if err != nil || report2.Changed || !bytes.Equal(again, out) || len(report2.Applied)+len(report2.Removed) != 0 {
				t.Fatalf("not idempotent: %v %+v", err, report2)
			}
			golden := filepath.Join("testdata/upgrade/golden", name)
			upgradeGolden(t, golden+".yml", out)
			raw, _ := json.MarshalIndent(report, "", "  ")
			upgradeGolden(t, golden+".report.json", append(raw, '\n'))
		})
	}
}

func TestUpgradeCurrentConfigIsUntouched(t *testing.T) {
	raw, err := os.ReadFile("../doc/config.yml")
	if err != nil {
		t.Fatal(err)
	}
	out, report, err := UpgradeConfig(raw, EnvExpandAll())
	if err != nil || report.Changed || !bytes.Equal(out, raw) || !report.Valid {
		t.Fatalf("doc/config.yml changed or invalid: %v %+v", err, report)
	}
}

func TestUpgradeReportCarriesNoValues(t *testing.T) {
	legacy := "exchange: {name: binance, binance: {fees: {x: 1}}}\nmarket_type: spot\nstake_currency: [USDT]\n" +
		"accounts:\n  u:\n    binance:\n      prod: {api_key: SECRETKEY, api_secret: SECRETVAL}\nbogus_secret_knob: SECRETKNOB\n"
	_, report, err := UpgradeConfig([]byte(legacy), EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	raw, _ := json.Marshal(report)
	for _, secret := range []string{"SECRETKEY", "SECRETVAL", "SECRETKNOB"} {
		if strings.Contains(string(raw), secret) {
			t.Errorf("report leaks %s: %s", secret, raw)
		}
	}
}

func TestUpgradeRuleCoverage(t *testing.T) {
	covered := map[string]bool{}
	files, _ := filepath.Glob("testdata/upgrade/golden/*.report.json")
	for _, file := range files {
		raw, _ := os.ReadFile(file)
		var report UpgradeReport
		if err := json.Unmarshal(raw, &report); err != nil {
			t.Fatal(err)
		}
		for _, item := range report.Applied {
			covered[item.Rule] = true
		}
	}
	for _, id := range UpgradeRuleIDs() {
		if !covered[id] {
			t.Errorf("rule %s is exercised by no golden fixture", id)
		}
	}
}

func TestUpgradeRejectsNonMapping(t *testing.T) {
	if _, _, err := UpgradeConfig([]byte("- a\n- b\n"), EnvExpandAll()); err == nil {
		t.Fatal("accepted a sequence root")
	}
}

// An upgraded configuration keeps its ${VAR} references as written (the rewrite works on YAML nodes, never on
// expanded values), and a variable the upgrading machine does not define does not make it invalid.
func TestUpgradeKeepsEnvReferencesUnexpanded(t *testing.T) {
	t.Setenv("BB_UPG_SET", "EXPANDEDVALUE")
	legacy := "exchange: {name: binance, binance: {fees: {x: 1}}}\nmarket_type: spot\nstake_currency: [USDT]\n" +
		"accounts:\n  u:\n    binance:\n      prod: {api_key: '${BB_UPG_SET}', api_secret: '${BB_UPG_UNSET}', note: '$${literal}'}\n"
	out, report, err := UpgradeConfig([]byte(legacy), EnvExpandAll())
	if err != nil {
		t.Fatal(err)
	}
	text := string(out)
	for _, want := range []string{"${BB_UPG_SET}", "${BB_UPG_UNSET}", "$${literal}"} {
		if !strings.Contains(text, want) {
			t.Errorf("placeholder %s lost:\n%s", want, text)
		}
	}
	if strings.Contains(text, "EXPANDEDVALUE") {
		t.Errorf("an expanded value was written:\n%s", text)
	}
	for _, review := range report.Review {
		if strings.Contains(review.Reason, CodeEnvVarMissing) {
			t.Errorf("an unset variable must not be reported: %+v", review)
		}
	}
	again, report2, err := UpgradeConfig(out, EnvExpandAll())
	if err != nil || report2.Changed || !bytes.Equal(again, out) {
		t.Fatalf("not idempotent: %v %+v", err, report2)
	}
}

// An account nesting the credentials of several venues used to name a different venue in the "still invalid"
// item on every run (map iteration order). Every report and output byte must be identical across runs.
func TestUpgradeConfigIsDeterministic(t *testing.T) {
	docs := map[string]string{
		"nested venues": `exchange:
  name: binance
  items:
    - name: binance
    - name: bybit
accounts:
  main:
    binance:
      prod: {api_key: k1, api_secret: s1}
    bybit:
      prod: {api_key: k2, api_secret: s2}
    okx:
      prod: {api_key: k3, api_secret: s3}
    gate:
      prod: {api_key: k4, api_secret: s4}
  other:
    huobi:
      prod: {api_key: k5, api_secret: s5}
    kraken:
      test: {api_key: k6, api_secret: s6}
`,
		"several bad keys": `market_type: spot
exchange: {name: binance}
accounts:
  a: {prod: {api_key: k, api_secret: s, bogus_one: 1, bogus_two: 2, bogus_three: 3}}
  b: {prod: {api_key: k, api_secret: s}, zeta: 1, alpha: 2, mid: 3}
run_policy:
  - {name: x, bogus_a: 1, bogus_b: 2, bogus_c: 3}
unknown_c: 1
unknown_a: 1
unknown_b: 1
`,
	}
	for name, doc := range docs {
		t.Run(name, func(t *testing.T) {
			first, firstReport, err := UpgradeConfig([]byte(doc), EnvDisabled())
			if err != nil {
				t.Fatal(err)
			}
			want, _ := json.Marshal(firstReport)
			for i := 0; i < 50; i++ {
				out, report, err := UpgradeConfig([]byte(doc), EnvDisabled())
				if err != nil {
					t.Fatal(err)
				}
				got, _ := json.Marshal(report)
				if string(got) != string(want) || string(out) != string(first) {
					t.Fatalf("run %d differs:\n%s\n%s", i, got, want)
				}
			}
		})
	}
}
