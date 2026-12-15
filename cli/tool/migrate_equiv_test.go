package tool

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// equivDir holds the equivalence fixtures: old (v0.9.7) strategies and configurations, their converted form, the
// bundled bars and the old engine's golden orders (see doc/project/04_strategy_runtime.md, 批量转换命令).
const equivDir = "../../strat/migrate/testdata/equiv"

// copyEquivOld copies the old strategy sources (.go.txt -> .go) and the old case configurations into one scratch
// tree, the layout of a real old project, and returns the tree.
func copyEquivOld(t *testing.T, dir string) {
	t.Helper()
	put := func(src, dst string) {
		raw, err := os.ReadFile(src)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, raw, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	srcs, _ := filepath.Glob(filepath.Join(equivDir, "old/strat/*.go.txt"))
	for _, p := range srcs {
		put(p, filepath.Join(dir, "strat", strings.TrimSuffix(filepath.Base(p), ".txt")))
	}
	cfgs, _ := filepath.Glob(filepath.Join(equivDir, "old/cases*/*.yml"))
	for _, p := range cfgs {
		put(p, filepath.Join(dir, "cases", filepath.Base(p)))
	}
	if len(srcs) < 8 || len(cfgs) < 8 {
		t.Fatalf("equivalence fixtures missing: %d sources, %d configurations", len(srcs), len(cfgs))
	}
}

// The batch command converts the old equivalence project with no manual site, the result equals the checked-in
// converted files (the ones the entry-level equivalence test runs), and converting it again changes nothing.
func TestMigrateEquivalenceProjectGolden(t *testing.T) {
	in := t.TempDir()
	copyEquivOld(t, in)
	out := filepath.Join(t.TempDir(), "out")
	rep, err := RunMigration([]string{in}, MigrationOptions{Out: out, BtCompat: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	if rep.NeedsManual || rep.Summary.Failed != 0 || rep.Summary.ManualSites != 0 {
		t.Fatalf("the equivalence project needs manual work: %+v", rep.Summary)
	}
	for _, f := range rep.Files {
		if f.Status != StatusConverted && f.Status != StatusUnchanged {
			t.Fatalf("%s: %s", f.Path, f.Status)
		}
	}
	update := os.Getenv("UPDATE_GOLDEN") == "1"
	check := func(rel, goldenRel string) {
		got, err := os.ReadFile(filepath.Join(out, rel))
		if err != nil {
			t.Fatal(err)
		}
		golden := filepath.Join(equivDir, "new", goldenRel)
		if update {
			if err := os.MkdirAll(filepath.Dir(golden), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(golden, got, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		want, err := os.ReadFile(golden)
		if err != nil || !bytes.Equal(got, want) {
			t.Fatalf("converted %s differs from %s (UPDATE_GOLDEN=1 regenerates): %v", rel, golden, err)
		}
	}
	for _, f := range rep.Files {
		rel := filepath.FromSlash(f.Path)
		check(rel, rel)
	}
	// converting the converted tree is a no-op
	again, err := RunMigration([]string{out}, MigrationOptions{DryRun: true, BtCompat: "auto"})
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range again.Files {
		if f.Status == StatusConverted || f.Status == StatusConvertedManual {
			t.Fatalf("second conversion changed %s", f.Path)
		}
	}
}
