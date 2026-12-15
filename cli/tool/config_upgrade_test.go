package tool

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

const legacyConfigDir = "../../config/testdata/upgrade/legacy"

// Whatever the upgrader reports as valid must pass `tool validate-config` (ok: true).
func TestUpgradedConfigsPassValidateConfig(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join(legacyConfigDir, "*.yml"))
	if len(files) < 10 {
		t.Fatalf("legacy corpus missing: %d files", len(files))
	}
	for _, file := range files {
		t.Run(filepath.Base(file), func(t *testing.T) {
			res, err := UpgradeConfigFile(file, nil, config.EnvExpandAll(), config.UpgradeOptions{})
			if err != nil {
				t.Fatal(err)
			}
			// the corpus references credential variables; validation needs them defined (the upgrade itself does not)
			for _, m := range regexp.MustCompile(`\$\{([A-Za-z_][A-Za-z0-9_]*)\}`).FindAllStringSubmatch(res.YAML, -1) {
				t.Setenv(m[1], "x")
			}
			got := ValidateConfig(&config.LoadOptions{ConfigData: res.YAML, NoDefault: true, Env: config.EnvExpandAll()}, true)
			// a live configuration has no backtest time range; that is the only problem allowed
			for _, problem := range got.Problems {
				if problem.Code == "time_range_required" {
					return
				}
			}
			if !got.OK {
				t.Fatalf("validate-config rejects the upgraded config: %+v\n%s", got.Problems, res.YAML)
			}
		})
	}
}

func TestConfigUpgradeJSONGolden(t *testing.T) {
	legacy := "exchange: {name: binance, binance: {proxy: 'http://u:SECRET_SENTINEL@h:1'}}\nmarket_type: linear\ncontract_type: swap\n" +
		"stake_currency: [USDT]\nlow_cost_action: ignore\ntime_start: '20240101'\ntime_end: '20240201'\n" +
		"accounts:\n  main:\n    binance:\n      prod: {api_key: SECRET_SENTINEL, api_secret: SECRET_SENTINEL}\n" +
		"run_policy:\n  - {name: Demo, run_timeframes: [1h]}\n"
	path := filepath.Join(t.TempDir(), "old.yml")
	if err := os.WriteFile(path, []byte(legacy), 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := NewConfigUpgrade()
	var stdout bytes.Buffer
	cmd.SetOut(&stdout)
	cmd.SetArgs([]string{"--json", path})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	var env struct {
		Version int                 `json:"version"`
		Data    ConfigUpgradeResult `json:"data"`
	}
	if err := json.Unmarshal(stdout.Bytes(), &env); err != nil {
		t.Fatal(err)
	}
	if env.Version != 1 || env.Data.SchemaVersion != config.UpgradeSchemaVersion || !env.Data.Valid || !env.Data.Changed {
		t.Fatalf("unexpected result: %s", stdout.String())
	}
	// the report (not the YAML) never carries values
	report, _ := json.MarshalIndent(env.Data.UpgradeReport, "", "  ")
	if strings.Contains(string(report), "SECRET_SENTINEL") {
		t.Fatalf("report leaks a value: %s", report)
	}
	report = append(report, '\n')
	const golden = "testdata/config_upgrade.golden.json"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(golden, report, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil || !bytes.Equal(report, want) {
		t.Fatalf("config-upgrade report JSON changed (UPDATE_GOLDEN=1 regenerates): %v\n%s", err, report)
	}
	if !ValidateConfig(&config.LoadOptions{ConfigData: env.Data.YAML, NoDefault: true, Env: config.EnvExpandAll()}, true).OK {
		t.Fatalf("upgraded YAML is invalid:\n%s", env.Data.YAML)
	}
}
