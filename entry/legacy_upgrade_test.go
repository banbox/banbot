package entry

import (
	"bufio"
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

const legacyConfigYAML = "name: ban\nenv: prod\nmarket_type: spot\nexchange:\n  name: binance\nstake_currency: [USDT]\ntime_start: '20230701'\ntime_end: '20240101'\n"

func legacyTestProcess(t *testing.T) (*Process, string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "config.yml")
	if err := os.WriteFile(path, []byte(legacyConfigYAML), 0o600); err != nil {
		t.Fatal(err)
	}
	return &Process{Load: config.LoadOptions{DataDir: dir}}, path
}

func scriptedConsole(input string, interactive bool) (*legacyConsole, *bytes.Buffer) {
	out := &bytes.Buffer{}
	return &legacyConsole{In: bufio.NewReader(strings.NewReader(input)), Out: out, Interactive: interactive}, out
}

func TestOfferConfigUpgradeRewritesAfterAnswer(t *testing.T) {
	p, path := legacyTestProcess(t)
	ui, out := scriptedConsole("1\n", true)
	if !p.offerConfigUpgrade(ui) {
		t.Fatalf("upgrade was not applied:\n%s", out)
	}
	raw, _ := os.ReadFile(path)
	if strings.Contains(string(raw), "market_type") || !strings.Contains(string(raw), "markets:") {
		t.Fatalf("file not upgraded:\n%s", raw)
	}
	backups, _ := filepath.Glob(path + ".pre-upgrade-*.bak")
	if len(backups) != 1 {
		t.Fatalf("want one backup, got %v", backups)
	}
	if saved, _ := os.ReadFile(backups[0]); string(saved) != legacyConfigYAML {
		t.Fatalf("backup differs from the original:\n%s", saved)
	}
}

func TestOfferConfigUpgradeCancelChangesNothing(t *testing.T) {
	legacyConfigDeclined.Store(false)
	t.Cleanup(func() { legacyConfigDeclined.Store(false) })
	for _, input := range []string{"2\n", "", "x\n"} {
		p, path := legacyTestProcess(t)
		ui, _ := scriptedConsole(input, true)
		if p.offerConfigUpgrade(ui) {
			t.Fatalf("input %q upgraded", input)
		}
		if raw, _ := os.ReadFile(path); string(raw) != legacyConfigYAML {
			t.Fatalf("input %q changed the file", input)
		}
	}
}

func TestOfferConfigUpgradeUnattended(t *testing.T) {
	t.Setenv(LegacyUpgradeEnv, "")
	p, path := legacyTestProcess(t)
	ui, out := scriptedConsole("", false)
	if p.offerConfigUpgrade(ui) {
		t.Fatal("upgraded without a terminal and without opt-in")
	}
	if !strings.Contains(out.String(), LegacyUpgradeEnv) {
		t.Fatalf("the instructions do not name %s:\n%s", LegacyUpgradeEnv, out)
	}
	if raw, _ := os.ReadFile(path); string(raw) != legacyConfigYAML {
		t.Fatal("file changed")
	}
	t.Setenv(LegacyUpgradeEnv, "backup")
	ui, _ = scriptedConsole("", false)
	if !p.offerConfigUpgrade(ui) {
		t.Fatal("opt-in did not upgrade")
	}
}

func TestOfferConfigUpgradeIgnoresCurrentConfig(t *testing.T) {
	dir := t.TempDir()
	current := "name: ban\nenv: dry_run\nmarkets:\n  crypto:\n    venue: binance\n    type: spot\n    quote: [USDT]\nbase_currency: USDT\n"
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), []byte(current), 0o600); err != nil {
		t.Fatal(err)
	}
	ui, out := scriptedConsole("1\n", true)
	if (&Process{Load: config.LoadOptions{DataDir: dir}}).offerConfigUpgrade(ui) {
		t.Fatalf("a current configuration was offered an upgrade:\n%s", out)
	}
}

func TestUnattendedChoiceOnlyAcceptsSafeValues(t *testing.T) {
	for value, want := range map[string]string{"backup": "backup", "INPLACE": "inplace", "reset": "", "": "", "yes": ""} {
		t.Setenv(LegacyUpgradeEnv, value)
		if got := unattendedChoice(); got != want {
			t.Errorf("%q: got %q want %q", value, got, want)
		}
	}
}
