package datadir

import (
	"os"
	"path/filepath"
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
