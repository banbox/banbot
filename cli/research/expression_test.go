package research

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/spf13/cobra"
)

func TestExpressionCompileCommandsWithoutData(t *testing.T) {
	path := filepath.Join(t.TempDir(), "expression.yml")
	body := "schema_version: 1\ntimeframe: 1h\nbindings:\n  kline: {source: kline, timeframe: 1h}\noutputs:\n  momentum: 'cs.zscore(ts.return(kline.close, 3))'\n"
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"validate", "explain"} {
		cmd := expressionRoot()
		var out bytes.Buffer
		cmd.SetOut(&out)
		cmd.SetArgs([]string{name, "--spec", path})
		if err := cmd.Execute(); err != nil {
			t.Fatal(err)
		}
		var result struct {
			Hash      string
			Warmup    int
			TimeFrame string
		}
		if err := json.Unmarshal(out.Bytes(), &result); err != nil || result.Hash == "" || result.Warmup != 3 || result.TimeFrame != "1h" {
			t.Fatalf("compile output: %s (%v)", out.Bytes(), err)
		}
	}
	for _, invalid := range []string{body + "typo: 1\n", body + "---\n{}\n", strings.ReplaceAll(body, "timeframe:", "frequency:"), strings.Repeat(" ", (1<<20)+1)} {
		if err := os.WriteFile(path, []byte(invalid), 0600); err != nil {
			t.Fatal(err)
		}
		cmd := expressionRoot()
		cmd.SetOut(&bytes.Buffer{})
		cmd.SetErr(&bytes.Buffer{})
		cmd.SetArgs([]string{"validate", "--spec", path})
		if err := cmd.Execute(); err == nil {
			t.Fatal("invalid standalone spec accepted")
		}
	}
}

func expressionRoot() *cobra.Command {
	root := &cobra.Command{Use: "banbot"}
	AddExpressionCommands(root)
	return root
}

func runValidateJSON(t *testing.T, name, body string) (map[string]any, error) {
	t.Helper()
	path := filepath.Join(t.TempDir(), "expression.yml")
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	cmd := expressionRoot()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SetArgs([]string{name, "--spec", path, "--json"})
	err := cmd.Execute()
	var envelope map[string]any
	if jsonErr := json.Unmarshal(bytes.SplitN(out.Bytes(), []byte("\n"), 2)[0], &envelope); jsonErr != nil {
		t.Fatalf("not JSON: %s", out.Bytes())
	}
	return envelope, err
}

// TestValidateJSONReportsLocatedDiagnostics: a failing expression returns path/line/column/message with a stable
// code; a clean one lists its warnings (here a field the K-line catalog does not know).
func TestValidateJSONReportsLocatedDiagnostics(t *testing.T) {
	head := "schema_version: 1\ntimeframe: 1h\nbindings:\n  kline: {source: kline, timeframe: 1h}\noutputs:\n"
	for _, tc := range []struct {
		name, expr, code string
		line, col        int
	}{
		{"validate", "  alpha: |\n    kline.close +\n      nosuch(kline.close)\n", "unknown_function", 2, 3},
		{"explain", "  alpha: 'ts.ema(kline.close)'\n", "arity", 1, 1},
	} {
		envelope, err := runValidateJSON(t, tc.name, head+tc.expr)
		if err == nil {
			t.Fatalf("%s: expected a failing exit", tc.name)
		}
		fail, _ := envelope["error"].(map[string]any)
		details, _ := fail["details"].(map[string]any)
		list, _ := details["diagnostics"].([]any)
		if fail["code"] != "invalid_expression" || details["schema_version"] != float64(1) || len(list) != 1 {
			t.Fatalf("%s: envelope = %v", tc.name, envelope)
		}
		d := list[0].(map[string]any)
		if d["severity"] != "error" || d["code"] != tc.code || d["path"] != "outputs.alpha" || d["line"] != float64(tc.line) || d["column"] != float64(tc.col) || d["message"] == "" {
			t.Fatalf("%s: diagnostic = %v", tc.name, d)
		}
	}
	envelope, err := runValidateJSON(t, "validate", head+"  alpha: 'kline.close * kline.my_col'\n")
	if err != nil {
		t.Fatal(err)
	}
	data, _ := envelope["data"].(map[string]any)
	warnings, _ := data["diagnostics"].([]any)
	if data["schema_version"] != float64(1) || len(warnings) != 1 || warnings[0].(map[string]any)["code"] != "unknown_field" || warnings[0].(map[string]any)["severity"] != "warning" {
		t.Fatalf("data = %v", data)
	}
}

// TestValidateJSONGolden pins the shape of the failure details and of the success payload.
func TestValidateJSONGolden(t *testing.T) {
	head := "schema_version: 1\ntimeframe: 1h\nbindings:\n  kline: {source: kline, timeframe: 1h}\noutputs:\n"
	failure, _ := runValidateJSON(t, "validate", head+"  alpha: 'kline.close + nosuch(kline.close)'\n")
	success, _ := runValidateJSON(t, "explain", head+"  alpha: 'kline.close * kline.my_col'\n")
	got, err := json.MarshalIndent(map[string]any{"failure": failure, "success": success}, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	got = append(got, '\n')
	const path = "testdata/validate_diagnostics.golden.json"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || string(want) != string(got) {
		t.Fatalf("validate payload changed (err=%v), got:\n%s", err, got)
	}
}

// TestExpressionFailureCodeIsTheSameInEveryOutputMode: a user error in the specification carries the same code
// under `--json` (envelope) and without it (the fatal line of `--error-format json`), with a non-zero exit in both.
func TestExpressionFailureCodeIsTheSameInEveryOutputMode(t *testing.T) {
	head := "schema_version: 1\ntimeframe: 1h\nbindings:\n  kline: {source: kline, timeframe: 1h}\noutputs:\n"
	for _, tc := range []struct{ name, body, code string }{
		{"unknown function", head + "  alpha: 'nosuch(kline.close)'\n", "invalid_expression"},
		{"unknown yaml key", head + "  alpha: 'kline.close'\ntypo: 1\n", "invalid_expression"},
		{"unreadable", "", "invalid_expression"},
		{"missing spec", "", "invalid_arguments"},
	} {
		for _, name := range []string{"validate", "explain"} {
			args := []string{name}
			if tc.name != "missing spec" {
				path := filepath.Join(t.TempDir(), "expression.yml")
				if tc.name != "unreadable" {
					if err := os.WriteFile(path, []byte(tc.body), 0600); err != nil {
						t.Fatal(err)
					}
				}
				args = append(args, "--spec", path)
			}
			var codes []string
			for _, extra := range [][]string{nil, {"--json"}} {
				cmd := expressionRoot()
				var out bytes.Buffer
				cmd.SetOut(&out)
				cmd.SetErr(&bytes.Buffer{})
				cmd.SetArgs(append(append([]string{}, args...), extra...))
				err := cmd.Execute()
				if err == nil {
					t.Fatalf("%s %s %v: no error", tc.name, name, extra)
				}
				var exit cmdkit.QueryExit
				if errors.As(err, &exit) {
					var envelope struct{ Error struct{ Code string } }
					if err := json.NewDecoder(&out).Decode(&envelope); err != nil {
						t.Fatalf("%s %s: %v: %s", tc.name, name, err, out.Bytes())
					}
					codes = append(codes, envelope.Error.Code)
					if exit.Code == 0 {
						t.Fatalf("%s %s: exit 0", tc.name, name)
					}
					continue
				}
				fatal, status := cmdkit.ClassifyError(err)
				if status == 0 {
					t.Fatalf("%s %s %v: exit 0", tc.name, name, extra)
				}
				codes = append(codes, fatal.Code)
			}
			if codes[0] != tc.code || codes[1] != tc.code {
				t.Errorf("%s %s: codes %v, want %s in both modes", tc.name, name, codes, tc.code)
			}
		}
	}
}
