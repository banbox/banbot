package childenv_test

import (
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/banbox/banbot/pkg/childenv"
	_ "github.com/banbox/banbot/testguard"
)

// canaries are variables with the names of provider credentials; a child must see none of them.
var canaries = []string{"ZZCANARY_OPENAI_API_KEY", "ZZCANARY_DB_PASSWORD", "ZZCANARY_JWT_SECRET", "ZZCANARY_TELEGRAM_TOKEN"}

const childMarker = "BANBOT_CHILDENV_TEST_NAMES"

// TestMain lets the test binary act as the child: it prints the names, never the values, of its variables.
func TestMain(m *testing.M) {
	if slices.Contains(os.Args, childMarker) {
		for _, kv := range os.Environ() {
			name, _, _ := strings.Cut(kv, "=")
			os.Stdout.WriteString(name + "\n")
		}
		os.Stdout.WriteString("HOME-is-empty=" + map[bool]string{true: "yes", false: "no"}[emptyDir(os.Getenv("HOME"))] + "\n")
		os.Exit(0)
	}
	os.Exit(m.Run())
}

func emptyDir(dir string) bool {
	entries, err := os.ReadDir(dir)
	return err == nil && len(entries) == 0
}

func childNames(t *testing.T, env []string) []string {
	t.Helper()
	cmd := exec.Command(os.Args[0], childMarker)
	cleanup, err := childenv.Isolate(cmd, env)
	if err != nil {
		t.Fatal(err)
	}
	defer cleanup()
	out, err := cmd.Output()
	if err != nil {
		t.Fatal(err)
	}
	return strings.Fields(string(out))
}

func TestStrategyChildSeesNoCanary(t *testing.T) {
	for _, name := range canaries {
		t.Setenv(name, "x")
	}
	t.Setenv("ZZCANARY_REFERENCED", "x")
	t.Setenv("ZZCANARY_DECLARED", "x")
	t.Setenv(childenv.PassEnv, "ZZCANARY_DECLARED")
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "config.local.yml"), []byte("a: ${ZZCANARY_REFERENCED}\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	names := childNames(t, childenv.Strategy(childenv.ConfigRefs(dir)...))
	for _, name := range canaries {
		if slices.Contains(names, name) {
			t.Errorf("child sees %s", name)
		}
	}
	for _, name := range []string{"ZZCANARY_REFERENCED", "ZZCANARY_DECLARED", "PATH", "HOME-is-empty=yes"} {
		if !slices.Contains(names, name) {
			t.Errorf("child lacks %s", name)
		}
	}
}

func TestConfigRefsReadsNamedConfigs(t *testing.T) {
	dir := t.TempDir()
	task := filepath.Join(t.TempDir(), "task.yml")
	for path, text := range map[string]string{task: "k: ${A_TASK}", filepath.Join(dir, "sub.conf"): "k: ${A_SUB:-x}"} {
		if err := os.WriteFile(path, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	got := childenv.ConfigRefs(dir, "backtest", "-config", task, "--config=@sub.conf")
	slices.Sort(got)
	if !slices.Equal(got, []string{"A_SUB", "A_TASK"}) {
		t.Fatalf("references %v", got)
	}
}

func TestBuildEnvHidesCredentialsAndHome(t *testing.T) {
	for _, name := range canaries {
		t.Setenv(name, "x")
	}
	env, err := childenv.Build(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	home := os.Getenv("HOME")
	for _, kv := range env {
		name, value, _ := strings.Cut(kv, "=")
		if slices.Contains(canaries, name) {
			t.Errorf("build sees %s", name)
		}
		if name == "HOME" && value == home {
			t.Error("build has the user's HOME")
		}
	}
}
