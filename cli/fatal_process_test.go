package cli

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
)

func TestFatalErrorsAreOneJSONLineWithAClassifiedExit(t *testing.T) {
	for _, tc := range []struct {
		name  string
		args  []string
		code  string
		exit  int
		field string
	}{
		{"unknown flag", []string{"backtest", "--bogus", "--error-format", "json"}, "invalid_arguments", cmdkit.ExitUsage, ""},
		{"bad progress format", []string{"backtest", "--progress-format", "xml", "--error-format", "json", "--no-default", "--config-data", "x: 1"}, "invalid_arguments", cmdkit.ExitUsage, ""},
		{"closed progress fd", []string{"backtest", "--progress-format", "json", "--progress-fd", "97", "--no-default", "--config-data", "x: 1"}, "invalid_arguments", cmdkit.ExitUsage, ""},
		{"unknown config key", []string{"backtest", "--error-format=json", "--no-default", "--config-data", "SECRET_SENTINEL_key: 1\n"}, "bad_config", cmdkit.ExitConfig, "SECRET_SENTINEL_key"},
		// the root flag works before the subcommand as well as after it
		{"leading error-format flag", []string{"--error-format", "json", "backtest", "--no-default", "--config-data", "SECRET_SENTINEL_key: 1\n"}, "bad_config", cmdkit.ExitConfig, "SECRET_SENTINEL_key"},
		{"leading error-format=json", []string{"--error-format=json", "backtest", "--bogus"}, "invalid_arguments", cmdkit.ExitUsage, ""},
		{"yaml syntax", []string{"backtest", "--error-format", "json", "--no-default", "--config-data", "[SECRET_SENTINEL"}, "bad_config", cmdkit.ExitConfig, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, exit := runJSONQueryProcess(t, tc.args)
			lines := strings.Split(strings.TrimSpace(string(stderr)), "\n")
			var fatal cmdkit.FatalError
			last := lines[len(lines)-1]
			if err := json.Unmarshal([]byte(last), &fatal); err != nil {
				t.Fatalf("stderr is not a JSON line: %q (%v)", stderr, err)
			}
			if exit != tc.exit || fatal.Code != tc.code || fatal.SchemaVersion != 1 || fatal.Message == "" || fatal.Field != tc.field {
				t.Fatalf("exit=%d fatal=%+v stdout=%q", exit, fatal, stdout)
			}
			if strings.Contains(last, "SECRET_SENTINEL") && tc.name == "yaml syntax" {
				t.Fatalf("yaml input echoed: %s", last)
			}
			if bytes.Count(stderr, []byte(`"schema_version"`)) != 1 {
				t.Fatalf("expected exactly one JSON error line: %q", stderr)
			}
		})
	}
}

func TestTextErrorsKeepExitOne(t *testing.T) {
	_, stderr, exit := runJSONQueryProcess(t, []string{"backtest", "--no-default", "--config-data", "[x"})
	if exit != 1 || !strings.HasPrefix(string(stderr), "Error: ") {
		t.Fatalf("exit=%d stderr=%q", exit, stderr)
	}
}

func TestStripRootFlags(t *testing.T) {
	for _, tc := range []struct {
		args []string
		want string
	}{
		{[]string{"--error-format", "json", "tool", "x"}, "tool x"},
		{[]string{"--error-format=json", "--port", "1"}, "--port 1"},
		{[]string{"--error-format", "json"}, ""},
		{[]string{"tool", "--error-format", "json"}, "tool --error-format json"},
		{[]string{"--port", "1"}, "--port 1"},
	} {
		if got := strings.Join(stripRootFlags(tc.args), " "); got != tc.want {
			t.Errorf("stripRootFlags(%v) = %q, want %q", tc.args, got, tc.want)
		}
	}
	for _, args := range [][]string{{"--error-format", "json", "--port", "1"}, {"--port", "1"}} {
		if !isImplicitWebInvocation(stripRootFlags(args)) {
			t.Errorf("%v must stay the implicit web command", args)
		}
	}
	if isImplicitWebInvocation(stripRootFlags([]string{"--error-format", "json", "tool", "x"})) {
		t.Error("a subcommand after the root flag must not be the implicit web command")
	}
}
