package cli

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/cli/tool"
	"github.com/banbox/banbot/internal/testenv/factorfx"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/opt/repro"
)

func TestBacktestCompareProcess(t *testing.T) {
	if os.Getenv("BANBOT_TEST_COMPARE_PROCESS") == "1" {
		os.Args = append([]string{"banbot", "tool", "compare-backtests"}, os.Args[2:]...)
		RunCmd()
		os.Exit(0)
	}
	report := func(equity string) string {
		dir := t.TempDir()
		for name, text := range map[string]string{
			"detail.json": `{"orderNum":0,"plots":{"labels":["t"],"real":[` + equity + `]}}`,
			"orders.csv":  "symbol,entAt,exitAt,strategy,profit\n",
		} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
		}
		return dir
	}
	left, same, different := report("1.0"), report("1"), report("2")
	for _, tc := range []struct {
		name  string
		args  []string
		code  int
		equal bool
		path  string
	}{
		{"equal", []string{left, same}, 0, true, ""},
		{"different", []string{left, different}, 1, false, "/reports/main/detail/plots/real/0"},
		{"missing artifact", []string{left, t.TempDir()}, 2, false, ""},
		{"missing argument", []string{left}, 2, false, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cmd := exec.CommandContext(t.Context(), os.Args[0], append([]string{"-test.run=^TestBacktestCompareProcess$"}, tc.args...)...)
			cmd.Env = append(os.Environ(), "BANBOT_TEST_COMPARE_PROCESS=1")
			var stderr bytes.Buffer
			cmd.Stderr = &stderr
			raw, err := cmd.Output()
			var exit *exec.ExitError
			code := 0
			if errors.As(err, &exit) {
				code = exit.ExitCode()
			} else if err != nil {
				t.Fatal(err)
			}
			var output struct {
				repro.Comparison
				Error string `json:"error"`
			}
			if err := json.Unmarshal(raw, &output); err != nil || stderr.Len() != 0 || code != tc.code ||
				output.Version != repro.Version || output.Equal != tc.equal || (output.Error != "") != (code == 2) ||
				(output.Difference != nil && output.Difference.Path != tc.path) ||
				(output.Difference == nil && tc.path != "") {
				t.Fatalf("code=%d stderr=%q stdout=%q decode=%v", code, stderr.String(), raw, err)
			}
		})
	}
}

func TestBacktestCompareRealFactorReplay(t *testing.T) {
	dir, path := factorfx.FactorYAMLFixture(t)
	body, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	body = append(body, []byte("      research: {labels: []}\n")...)
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	left, right := filepath.Join(dir, "first"), filepath.Join(dir, "second")
	for _, out := range []string{left, right} {
		cmd := NewRootCommand()
		cmd.SetOut(&bytes.Buffer{})
		cmd.SetArgs([]string{"backtest", "--no-default", "--config", path, "--out", out})
		if err := cmd.Execute(); err != nil {
			t.Fatal(err)
		}
	}
	for _, name := range []string{"run.json", "events.jsonl"} {
		l, err := os.ReadFile(filepath.Join(left, name))
		if err != nil {
			t.Fatal(err)
		}
		r, err := os.ReadFile(filepath.Join(right, name))
		if err != nil || !bytes.Equal(l, r) {
			t.Fatalf("raw %s differs across replays: %v", name, err)
		}
	}
	result, err := tool.CompareBacktestDirs(t.Context(), []string{left, right})
	if err != nil || !result.Equal {
		t.Fatalf("compare = %+v, %v", result, err)
	}
}
