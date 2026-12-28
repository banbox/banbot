package tool

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/entry"
	_ "github.com/banbox/banbot/strat/examples" // the banbot binary registers them, so init picks one
	"golang.org/x/crypto/bcrypt"
)

func captureStdout(t *testing.T, run func()) string {
	t.Helper()
	file, err := os.CreateTemp(t.TempDir(), "stdout")
	if err != nil {
		t.Fatal(err)
	}
	old := os.Stdout
	os.Stdout = file
	defer func() { os.Stdout = old }()
	run()
	raw, err := os.ReadFile(file.Name())
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// A fresh install works for backtesting without any environment variable: `init` succeeds, and the configuration it
// wrote validates and loads as a backtest. The template's exchange credentials are a commented-out block: a live
// run needs them (uncommented they read ${BNB_API_KEY}/${BNB_API_SECRET}, and a missing variable is still a
// configuration error), a backtest does not.
func TestFreshInitNeedsNoEnvironmentForBacktest(t *testing.T) {
	t.Setenv("BNB_API_KEY", "")
	t.Setenv("BNB_API_SECRET", "")
	dir := t.TempDir()
	load := config.LoadOptions{DataDir: dir, Env: config.EnvExpandAll()}
	out := captureStdout(t, func() {
		if err := entry.RunInit(entry.Process{Load: load}); err != nil {
			t.Fatalf("init into an empty directory: %v", err)
		}
	})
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

	// the login has a random password, shown once; the file holds its hash only
	shown := regexp.MustCompile(`Dashboard login: user ban, password (\S+)`).FindStringSubmatch(out)
	users := spec.View().APIServer.Users
	if shown == nil || len(shown[1]) < 16 || len(users) != 1 || users[0].Password != "" ||
		bcrypt.CompareHashAndPassword([]byte(users[0].PasswordHash), []byte(shown[1])) != nil {
		t.Fatalf("login: %d users, output %q", len(users), out)
	}
	for _, name := range []string{"config.yml", "config.local.yml"} {
		if raw, err := os.ReadFile(filepath.Join(dir, name)); err != nil || strings.Contains(string(raw), shown[1]) {
			t.Fatalf("%s holds the plaintext password (%v)", name, err)
		}
	}
	// an existing workspace is left as it is
	again := captureStdout(t, func() {
		if err := entry.RunInit(entry.Process{Load: config.LoadOptions{DataDir: dir, Env: config.EnvExpandAll()}}); err != nil {
			t.Fatal(err)
		}
	})
	if strings.Contains(again, "Dashboard login") {
		t.Fatalf("second init: %q", again)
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
