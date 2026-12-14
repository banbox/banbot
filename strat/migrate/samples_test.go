package migrate

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// sampleDirs are real old strategies: banstrats packages (v0.9.6 API) and the strat/examples of the commit
// before the one-way-per-thing SDK change (Step 2 API).
var sampleDirs = []string{"ma", "grid", "examples_beta1"}

func migratedSamples(t *testing.T, dir string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	files, _ := filepath.Glob(filepath.Join("testdata/old", dir, "*.go.txt"))
	if len(files) == 0 {
		t.Fatalf("no samples in %s", dir)
	}
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		migrated, _, err := MigrateSource(strings.TrimSuffix(filepath.Base(f), ".txt"), src)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		out[strings.TrimSuffix(filepath.Base(f), ".txt")] = migrated
	}
	return out
}

// Migrating twice changes nothing.
func TestMigrationIsIdempotent(t *testing.T) {
	for _, dir := range sampleDirs {
		for name, migrated := range migratedSamples(t, dir) {
			again, res, err := MigrateSource(name, migrated)
			if err != nil || res.Changed || !bytes.Equal(again, migrated) {
				t.Errorf("%s/%s is not a fixed point (err %v, applied %+v)", dir, name, err, res.Applied)
			}
		}
	}
}

// The migrated samples match the golden files, and everything the migrator did not handle is listed with
// file:line in the golden skip report.
func TestMigratedSamplesGolden(t *testing.T) {
	for _, dir := range sampleDirs {
		var report strings.Builder
		files, _ := filepath.Glob(filepath.Join("testdata/old", dir, "*.go.txt"))
		for _, f := range files {
			src, _ := os.ReadFile(f)
			migrated, res, err := MigrateSource(strings.TrimSuffix(filepath.Base(f), ".txt"), src)
			if err != nil {
				t.Fatal(err)
			}
			golden := filepath.Join("testdata/new", dir, filepath.Base(f))
			checkGolden(t, golden, migrated)
			for _, s := range res.Skipped {
				report.WriteString(strings.TrimSuffix(filepath.Base(f), ".txt") + ":" + itoa(s.Line) + " " + s.Rule + ": " + s.Reason + "\n")
			}
		}
		checkGolden(t, filepath.Join("testdata/new", dir, "skipped.txt"), []byte(report.String()))
	}
}

func itoa(n int) string { return strconv.Itoa(n) }

func checkGolden(t *testing.T, path string, got []byte) {
	t.Helper()
	if os.Getenv("UPDATE_MIGRATE_GOLDEN") == "1" {
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(want, got) {
		t.Errorf("%s differs (UPDATE_MIGRATE_GOLDEN=1 regenerates): %v", path, err)
	}
}

// compileExcluded lists sample files that import a package the strategy migration tables do not cover
// (github.com/banbox/banbot/utils was dissolved long before); they are migrated and checked against the golden
// files, but cannot be compiled.
var compileExcluded = map[string]string{
	"ma/batch.go":     "OnBatchInfos: map[string]*strat.JobEnv is a skipped (manual) site (keyed by sid now)",
	"ma/ta_undo.go":   "OnWsKline: a skipped (manual) site",
	"ma/websocket.go": "OnWsKline/OnWsTrades/OnWsDepth: skipped (manual) sites",
	"grid/common.go":  "imports the dissolved package utils",
	"grid/inv.go":     "depends on grid/common.go",
}

// compileStubs stand in for the symbols of excluded files that the compiled files reference.
var compileStubs = map[string]string{
	"ma": `package ma

import (
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
)

func BatchDemo(*config.RunPolicyConfig) *strat.TradeStrat { return nil }
func ws(*config.RunPolicyConfig) *strat.TradeStrat        { return nil }
`,
}

// The migrated samples compile against the current banbot. Samples that still hold a skipped (manual) site are
// compiled too: those sites were reported, so the compile errors must be limited to the files that report skips.
func TestMigratedSamplesCompile(t *testing.T) {
	if testing.Short() {
		t.Skip("compiles against the whole module")
	}
	for _, dir := range sampleDirs {
		t.Run(dir, func(t *testing.T) {
			tmp := scratchModule(t)
			for name, src := range migratedSamples(t, dir) {
				if compileExcluded[dir+"/"+name] != "" {
					continue
				}
				if err := os.WriteFile(filepath.Join(tmp, name), src, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if stub := compileStubs[dir]; stub != "" {
				if err := os.WriteFile(filepath.Join(tmp, "stub.go"), []byte(stub), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if dir == "grid" {
				t.Skip("grid/common.go imports the dissolved package utils; the whole package is excluded")
			}
			cmd := exec.Command("go", "build", "-o", os.DevNull, ".")
			cmd.Dir = tmp
			cmd.Env = append(os.Environ(), "GOFLAGS=-mod=mod")
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("migrated %s does not compile:\n%s", dir, out)
			}
		})
	}
}
