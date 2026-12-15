package research

import (
	"bytes"
	"encoding/json"
	"os"
	"strings"
	"testing"

	"github.com/banbox/banbot/internal/testenv/factorfx"
	"github.com/spf13/cobra"
)

// sessionFixture is the archive fixture (4 instruments, close = 100 + sid*bar^2 on 8 hourly bars) with an
// expressions policy; screen is appended to it (may be empty).
func sessionFixture(t *testing.T, screen string) string {
	t.Helper()
	_, path := factorfx.FactorYAMLFixture(t)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	body := strings.Replace(string(raw), "name: MomentumVol", "name: Screened", 1) + `      expressions:
        schema_version: 1
        timeframe: 1h
        bindings:
          kline: {source: kline, timeframe: 1h}
        outputs:
          momentum: "cs.zscore(ts.return(kline.close, 1))"
` + screen
	if err := os.WriteFile(path, []byte(body), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

const screenYAML = `      screen:
        steps:
          - {name: high, expr: "kline.close > 110"}
        rank: {expr: "kline.close", order: desc}
        top: 2
`

// runQuery runs a command with args and returns its stdout and error.
func runQuery(t *testing.T, cmd *cobra.Command, args ...string) (string, error) {
	t.Helper()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetErr(&bytes.Buffer{})
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	cmd.SetArgs(args)
	err := cmd.Execute()
	return out.String(), err
}

func goldenJSON(t *testing.T, name string, body string) {
	t.Helper()
	var tree any
	if err := json.Unmarshal([]byte(body), &tree); err != nil {
		t.Fatal(err, body)
	}
	got, _ := json.MarshalIndent(tree, "", "  ")
	path := "testdata/" + name
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, append(got, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || strings.TrimSpace(string(want)) != string(got) {
		t.Fatalf("%s changed (err=%v), got:\n%s", name, err, got)
	}
}

func TestScreenCommandJSONGolden(t *testing.T) {
	path := sessionFixture(t, screenYAML)
	out, err := runQuery(t, NewScreen(), "--no-default", "--config", path, "--asof", "1970-01-01T05:00:00Z", "--from", "1970-01-01T01:00:00Z", "--json")
	if err != nil {
		t.Fatal(err, out)
	}
	var env struct {
		Version int
		Data    json.RawMessage
	}
	if err := json.Unmarshal([]byte(out), &env); err != nil || env.Version != 1 {
		t.Fatalf("envelope %s: %v", out, err)
	}
	goldenJSON(t, "screen.golden.json", string(env.Data))
	// text mode prints the funnel lines
	text, err := runQuery(t, NewScreen(), "--no-default", "--config", path, "--asof", "1970-01-01T05:00:00Z", "--from", "1970-01-01T01:00:00Z")
	if err != nil || !strings.Contains(text, "candidates") || !strings.Contains(text, "rank") {
		t.Fatalf("text = %q err = %v", text, err)
	}
}

func queryErrorCode(t *testing.T, out string) string {
	t.Helper()
	var env struct{ Error struct{ Code string } }
	if err := json.Unmarshal([]byte(out), &env); err != nil {
		t.Fatalf("not an envelope: %q", out)
	}
	return env.Error.Code
}

func TestScreenCommandTypedErrors(t *testing.T) {
	path := sessionFixture(t, screenYAML)
	plain := sessionFixture(t, "")
	for name, tc := range map[string]struct {
		args []string
		code string
	}{
		"no asof":     {[]string{"--no-default", "--config", path, "--json"}, "invalid_arguments"},
		"no screen":   {[]string{"--no-default", "--config", plain, "--asof", "1970-01-01T05:00:00Z", "--from", "1970-01-01T01:00:00Z", "--json"}, "no_screen"},
		"no decision": {[]string{"--no-default", "--config", path, "--asof", "1970-01-01T00:20:00Z", "--from", "1970-01-01T00:10:00Z", "--json"}, "no_decision"},
		"bad policy":  {[]string{"--no-default", "--config", path, "--policy", "nope", "--asof", "1970-01-01T05:00:00Z", "--json"}, "invalid_arguments"},
	} {
		out, err := runQuery(t, NewScreen(), tc.args...)
		if err == nil || queryErrorCode(t, out) != tc.code {
			t.Fatalf("%s: err=%v out=%s", name, err, out)
		}
	}
}

func TestFactorValuesCommandJSONGoldenAndBounds(t *testing.T) {
	path := sessionFixture(t, "")
	base := []string{"--no-default", "--config", path, "--sid", "2,1", "--from", "1970-01-01T03:00:00Z", "--to", "1970-01-01T04:00:00Z"}
	out, err := runQuery(t, NewFactorValues(), append(base, "--json")...)
	if err != nil {
		t.Fatal(err, out)
	}
	var env struct{ Data json.RawMessage }
	if err := json.Unmarshal([]byte(out), &env); err != nil {
		t.Fatal(err)
	}
	goldenJSON(t, "factor_values.golden.json", string(env.Data))

	out, err = runQuery(t, NewFactorValues(), append(base, "--max-rows", "2", "--json")...)
	if err == nil || queryErrorCode(t, out) != "bounds_exceeded" {
		t.Fatalf("rows bound: err=%v out=%s", err, out)
	}
	var env2 struct {
		Error struct{ Details map[string]any }
	}
	_ = json.Unmarshal([]byte(out), &env2)
	if env2.Error.Details["bound"] != "rows" || env2.Error.Details["limit"] != float64(2) {
		t.Fatalf("details = %v", env2.Error.Details)
	}
	out, err = runQuery(t, NewFactorValues(), "--no-default", "--config", path, "--sid", "1", "--from", "1970-01-01T01:00:00Z", "--to", "1970-01-01T08:00:00Z", "--max-days", "1", "--json")
	if err != nil {
		t.Fatalf("a window within the day bound must pass: %v %s", err, out)
	}
	out, err = runQuery(t, NewFactorValues(), "--no-default", "--config", path, "--sid", "1", "--from", "2020-01-01T00:00:00Z", "--to", "2020-03-01T00:00:00Z", "--max-days", "30", "--json")
	if err == nil || queryErrorCode(t, out) != "bounds_exceeded" {
		t.Fatalf("span bound: err=%v out=%s", err, out)
	}
	out, err = runQuery(t, NewFactorValues(), "--no-default", "--config", path, "--json")
	if err == nil || queryErrorCode(t, out) != "invalid_arguments" {
		t.Fatalf("missing arguments: err=%v out=%s", err, out)
	}
}
