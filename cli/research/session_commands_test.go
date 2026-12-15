package research

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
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
		"no asof":         {[]string{"--no-default", "--config", path, "--json"}, "invalid_arguments"},
		"no screen":       {[]string{"--no-default", "--config", plain, "--asof", "1970-01-01T05:00:00Z", "--from", "1970-01-01T01:00:00Z", "--json"}, "no_screen"},
		"no decision":     {[]string{"--no-default", "--config", path, "--asof", "1970-01-01T00:20:00Z", "--from", "1970-01-01T00:10:00Z", "--json"}, "no_decision"},
		"from after asof": {[]string{"--no-default", "--config", path, "--asof", "1970-01-01T03:00:00Z", "--from", "1970-01-01T05:00:00Z", "--json"}, "no_decision"},
		"bad policy":      {[]string{"--no-default", "--config", path, "--policy", "nope", "--asof", "1970-01-01T05:00:00Z", "--json"}, "invalid_arguments"},
	} {
		out, err := runQuery(t, NewScreen(), tc.args...)
		if err == nil || queryErrorCode(t, out) != tc.code {
			t.Fatalf("%s: err=%v out=%s", name, err, out)
		}
	}
}

// no_decision carries the reason, the decision interval and the earliest usable start in the error details.
func TestScreenNoDecisionDetails(t *testing.T) {
	path := sessionFixture(t, screenYAML)
	out, err := runQuery(t, NewScreen(), "--no-default", "--config", path, "--asof", "1970-01-01T00:20:00Z", "--from", "1970-01-01T00:10:00Z", "--json")
	if err == nil {
		t.Fatal(out)
	}
	var env struct {
		Error struct {
			Code    string
			Details map[string]any
		}
	}
	if jsonErr := json.Unmarshal([]byte(out), &env); jsonErr != nil || env.Error.Code != "no_decision" {
		t.Fatalf("%s %v", out, jsonErr)
	}
	d := env.Error.Details
	if d["reason"] != "from_not_aligned" || d["decision_interval_ms"] != float64(3_600_000) || d["from_ms"] != float64(600_000) {
		t.Fatalf("details = %v", d)
	}
	if ms, ok := d["earliest_from_ms"].(float64); !ok || int64(ms)%3_600_000 != 0 || d["earliest_from"] == "" {
		t.Fatalf("details = %v", d)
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

// tsOnlyConfig is a configuration with a time-series policy only.
func tsOnlyConfig(t *testing.T) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "ts.yml")
	body := "config_version: 2\nwallet_amounts: {USD: 10000}\nrun_policy:\n  - name: Plain\n    engine: time_series\n    run_timeframes: [1h]\n"
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// A configuration without a factor policy is reported as no_factor_policy by every factor-session command,
// before any query stage runs.
func TestSessionCommandsReportNoFactorPolicy(t *testing.T) {
	path := tsOnlyConfig(t)
	for name, tc := range map[string]struct {
		cmd  *cobra.Command
		args []string
	}{
		"screen":        {NewScreen(), []string{"--asof", "1970-01-01T05:00:00Z"}},
		"screen from":   {NewScreen(), []string{"--asof", "1970-01-01T05:00:00Z", "--from", "1970-01-01T01:00:00Z"}},
		"factor-values": {NewFactorValues(), []string{"--sid", "1", "--from", "1970-01-01T03:00:00Z", "--to", "1970-01-01T04:00:00Z"}},
	} {
		args := append([]string{"--no-default", "--config", path, "--json"}, tc.args...)
		out, err := runQuery(t, tc.cmd, args...)
		if err == nil || queryErrorCode(t, out) != "no_factor_policy" {
			t.Fatalf("%s: err=%v out=%s", name, err, out)
		}
	}
}

// A start after the as-of time answers no_decision/from_after_asof (the designed reason), not a generic failure.
func TestScreenFromAfterAsOfDetails(t *testing.T) {
	path := sessionFixture(t, screenYAML)
	out, err := runQuery(t, NewScreen(), "--no-default", "--config", path, "--asof", "1970-01-01T03:00:00Z", "--from", "1970-01-01T05:00:00Z", "--json")
	if err == nil {
		t.Fatal(out)
	}
	var env struct {
		Error struct {
			Code    string
			Details map[string]any
		}
	}
	if jsonErr := json.Unmarshal([]byte(out), &env); jsonErr != nil || env.Error.Code != "no_decision" {
		t.Fatalf("%s %v", out, jsonErr)
	}
	d := env.Error.Details
	if d["reason"] != "from_after_asof" || d["from_ms"] != float64(5*3_600_000) || d["decision_interval_ms"] != float64(3_600_000) {
		t.Fatalf("details = %v", d)
	}
	if ms, ok := d["earliest_from_ms"].(float64); !ok || ms > 3*3_600_000 || int64(ms)%3_600_000 != 0 {
		t.Fatalf("details = %v", d)
	}
}

// dbConfigYAML is a factor policy over stored bars (no archive); database is appended to it.
func dbConfigYAML(t *testing.T, database string) string {
	t.Helper()
	body := `markets:
  m: {venue: alpaca, type: spot, profile: us_stock, asset: [stock]}
base_currency: USD
wallet_amounts: {USD: 1000000}
execution: {mode: weights, funding_policy: explicit-zero}
data: {pit_policy: static-approximation}
run_policy:
  - name: screened
    id: screened
    engine: factor
    run_timeframes: [1d]
    portfolio: {k: 1, long_notional: 1, short_notional: 0, mode: full}
    prices: {source: kline, timeframe: 1d, field: close}
    decision: {expiry_ms: 100000000}
    pairs: [FA, FB]
    expressions:
      schema_version: 1
      timeframe: 1d
      bindings:
        kline: {source: kline, timeframe: 1d}
      outputs:
        mom: "cs.zscore(ts.return(kline.close, 3))"
    screen:
      steps:
        - {name: above_mean, expr: "kline.close > ts.sma(kline.close, 4)"}
      rank: {expr: "ts.return(kline.close, 3)", order: desc}
      top: 2
` + database
	path := filepath.Join(t.TempDir(), "config.yml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

// The database failures of the session queries name their class: a configuration without a database section is
// bad_config/database_required, an unreachable database is db_conn_failed, and neither quotes the connection string.
func TestSessionQueriesNameTheDatabaseFailure(t *testing.T) {
	missing := dbConfigYAML(t, "")
	unreachable := dbConfigYAML(t, "database: {url: \"postgres://u:secretpw@localhost:1/db?sslmode=disable\", db_type: timescale}\n")
	unreadable := filepath.Join(t.TempDir(), "absent.yml")
	type want struct{ code, reason string }
	for name, tc := range map[string]struct {
		config string
		want   want
	}{
		"no database section": {missing, want{"bad_config", "database_required"}},
		"unreachable":         {unreachable, want{"db_conn_failed", ""}},
		"config unreadable":   {unreadable, want{"io_read_failed", ""}},
	} {
		for cmdName, run := range map[string]struct {
			cmd  func() *cobra.Command
			args []string
		}{
			"screen":        {NewScreen, []string{"--asof", "2024-05-10T07:13:00Z"}},
			"factor-values": {NewFactorValues, []string{"--sid", "1", "--from", "2024-05-01T00:00:00Z", "--to", "2024-05-05T00:00:00Z"}},
		} {
			args := append([]string{"--no-default", "--config", tc.config, "--json"}, run.args...)
			out, err := runQuery(t, run.cmd(), args...)
			if err == nil {
				t.Fatalf("%s %s: %s", cmdName, name, out)
			}
			var env struct {
				Error struct {
					Code, Message string
					Details       map[string]any
				}
			}
			if jsonErr := json.Unmarshal([]byte(out), &env); jsonErr != nil {
				t.Fatalf("%s %s: %q", cmdName, name, out)
			}
			if env.Error.Code != tc.want.code {
				t.Fatalf("%s %s: code %s, want %s (%s)", cmdName, name, env.Error.Code, tc.want.code, out)
			}
			if reason, _ := env.Error.Details["reason"].(string); reason != tc.want.reason {
				t.Fatalf("%s %s: reason %q (%s)", cmdName, name, reason, out)
			}
			for _, secret := range []string{"secretpw", "localhost", "absent.yml"} {
				if strings.Contains(out, secret) {
					t.Fatalf("%s %s leaks %q: %s", cmdName, name, secret, out)
				}
			}
		}
	}
}
