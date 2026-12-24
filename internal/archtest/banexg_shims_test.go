package archtest

import (
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// The shims below stand in for names banexg exports only after the release go.mod requires. They must go as soon as
// go.mod requires a release that has them. A build that replaces banexg (the website's) is not that release.
func TestBanexgShimsAreRemoved(t *testing.T) {
	out, err := exec.Command("go", "list", "-m", "-f", "{{if not .Replace}}{{.Version}} {{.Dir}}{{end}}", "github.com/banbox/banexg").Output()
	if err != nil {
		t.Fatal(err)
	}
	version, dir, ok := strings.Cut(strings.TrimSpace(string(out)), " ")
	if !ok {
		t.Skip("banexg is replaced or its source is not downloaded")
	}
	exports := func(pkg string) []string {
		names, err := exportedSurface(filepath.Join(dir, pkg), nil)
		if err != nil {
			t.Fatal(err)
		}
		return names
	}
	root := exports(".")
	for name := range pendingBanexgNames {
		if slices.Contains(root, name) {
			t.Errorf("banexg %s has %q: drop it from pendingBanexgNames and regenerate the snapshot (UPDATE_SDK_SURFACE=1)", version, name)
		}
	}
	if slices.Contains(exports("errs"), "const CodeClockSkew") {
		t.Errorf("banexg %s has errs.CodeClockSkew: replace core.ExgCodeClockSkew with it and delete the constant and its test", version)
	}
}
