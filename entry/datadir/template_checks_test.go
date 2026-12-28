package datadir

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
)

// What `bot init` writes must not ask to be upgraded or warn when it is loaded.
func TestSeededConfigPassesItsOwnChecks(t *testing.T) {
	dir := t.TempDir()
	if err := InitDataDirAt(dir); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"config.yml", "config.local.yml"} {
		raw, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatal(err)
		}
		_, report, err := config.UpgradeConfigWith(raw, config.EnvKeepLiteral(), config.UpgradeOptions{BtCompat: config.UpgradeCompatAuto})
		if err != nil {
			t.Fatal(err)
		}
		if report.Changed || len(report.Applied)+len(report.Removed) > 0 {
			t.Errorf("%s asks for an upgrade: %+v %+v", name, report.Applied, report.Removed)
		}
	}
	spec, err := config.LoadRuntimeSpec(&config.LoadOptions{DataDir: dir})
	if err != nil {
		t.Fatal(err)
	}
	if got := spec.Warnings(); len(got) > 0 {
		t.Errorf("warnings: %q", got)
	}
}

// A new workspace trades on paper with a sample strategy of the binary, or with none and a note saying so.
func TestSeededSampleStrategyFollowsTheBinary(t *testing.T) {
	for name, want := range map[string]string{"ma:demo": "name: ma:demo", "examples:ma_cross": "name: examples:ma_cross", "": "run_policy: []"} {
		sample, ok := PickSample(func(candidate string) bool { return candidate == name })
		if ok != (name != "") {
			t.Fatalf("PickSample(%q) = %v", name, ok)
		}
		var picked *Sample
		if ok {
			picked = &sample
		}
		dir := t.TempDir()
		if err := InitDataDirWith(dir, picked, ""); err != nil {
			t.Fatal(err)
		}
		raw, err := os.ReadFile(filepath.Join(dir, "config.local.yml"))
		if err != nil || !strings.Contains(string(raw), want) {
			t.Fatalf("%q: %v\n%s", name, err, raw)
		}
		spec, loadErr := config.LoadRuntimeSpec(&config.LoadOptions{DataDir: dir})
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		if env := spec.View().Env; env != "dry_run" {
			t.Fatalf("env = %q", env)
		}
	}
}
