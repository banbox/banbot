package tool

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	_ "github.com/banbox/banbot/strat/examples" // the banbot binary registers them, so init picks one
)

// A fresh install works for backtesting without any environment variable: `init` succeeds, and the configuration it
// wrote validates and loads as a backtest. The template's exchange credentials are a commented-out block: a live
// run needs them (uncommented they read ${BNB_API_KEY}/${BNB_API_SECRET}, and a missing variable is still a
// configuration error), a backtest does not.
func TestFreshInitNeedsNoEnvironmentForBacktest(t *testing.T) {
	t.Setenv("BNB_API_KEY", "")
	t.Setenv("BNB_API_SECRET", "")
	dir := t.TempDir()
	load := config.LoadOptions{DataDir: dir, Env: config.EnvExpandAll()}
	if err := entry.RunInit(entry.Process{Load: load}); err != nil {
		t.Fatalf("init into an empty directory: %v", err)
	}
	// every later command loads the same files
	spec, err := config.LoadRuntimeSpec(&load)
	if err != nil {
		t.Fatalf("backtest configuration load: %v", err)
	}
	if spec.View().TimeRange == nil || len(spec.View().Accounts) != 0 {
		t.Fatalf("time range %v, accounts %v", spec.View().TimeRange, spec.View().Accounts)
	}
	if len(spec.View().Policies) == 0 || spec.View().Policies[0].Name != "examples:ma_cross" || spec.View().Env != "dry_run" {
		t.Fatalf("a fresh workspace starts on paper with a sample of this binary: %q %v", spec.View().Env, spec.View().Policies)
	}
	for _, purpose := range []string{ValidateForBacktest, ValidateForConfig} {
		res := ValidateConfigFor(&config.LoadOptions{DataDir: dir, Env: config.EnvExpandAll()}, purpose, true)
		if !res.OK {
			t.Fatalf("validate-config --for %s on a fresh install: %+v", purpose, res.Problems)
		}
	}

	// the credential block is there to uncomment, and a live run with a missing variable still fails closed
	raw, readErr := os.ReadFile(filepath.Join(dir, "config.local.yml"))
	if readErr != nil {
		t.Fatal(readErr)
	}
	var live []string
	var inBlock bool
	for _, line := range strings.Split(string(raw), "\n") {
		if strings.HasPrefix(line, "# accounts:") {
			inBlock = true
		}
		if inBlock {
			line = strings.TrimPrefix(line, "# ")
		}
		live = append(live, line)
	}
	if !inBlock {
		t.Fatalf("config.local.yml has no commented-out accounts block:\n%s", raw)
	}
	uncommented := strings.Join(live, "\n")
	if _, err := config.LoadSpec(&config.LoadOptions{DataDir: dir, NoDefault: true, Configs: config.ArrString{filepath.Join(dir, "config.yml")}, ConfigData: uncommented, Env: config.EnvExpandAll()}, false); err == nil ||
		!strings.Contains(err.Error(), "BNB_API_KEY") {
		t.Fatalf("an uncommented credential block without its variables must be env_var_missing, got %v", err)
	}
	t.Setenv("BNB_API_KEY", "key")
	t.Setenv("BNB_API_SECRET", "secret")
	if _, err := config.LoadSpec(&config.LoadOptions{DataDir: dir, NoDefault: true, Configs: config.ArrString{filepath.Join(dir, "config.yml")}, ConfigData: uncommented, Env: config.EnvExpandAll()}, false); err != nil {
		t.Fatalf("with the variables set: %v", err)
	}
}
