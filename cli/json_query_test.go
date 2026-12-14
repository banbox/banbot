package cli

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/cli/cmdkit"
	"github.com/banbox/banbot/internal/testenv/factorfx"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
)

func TestJSONQueryProcess(t *testing.T) {
	if os.Getenv("BANBOT_TEST_JSON_QUERY") == "1" {
		// the parent puts "--" first so the test binary's flag parser leaves root flags before the subcommand alone
		rest := os.Args[2:]
		if len(rest) > 0 && rest[0] == "--" {
			rest = rest[1:]
		}
		os.Args = append([]string{"banbot"}, rest...)
		RunCmd()
		os.Exit(0)
	}
	write := func(dir, name, body string) {
		t.Helper()
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0600); err != nil {
			t.Fatal(err)
		}
	}
	report := func(profit string) string {
		dir := t.TempDir()
		write(dir, "detail.json", `{"startMS":1,"endMS":2,"orderNum":0,"totProfit":`+profit+`,"plots":{"labels":[],"real":[]},"sharpeRatio":null,"outDir":"SECRET_SENTINEL"}`)
		write(dir, "orders.csv", "symbol,entAt,exitAt,strategy,profit\n")
		return dir
	}
	left, right := report("1"), report("2")
	unified := t.TempDir()
	if err := os.Mkdir(filepath.Join(unified, "run"), 0700); err != nil {
		t.Fatal(err)
	}
	write(unified, "run/run.json", `{"Version":1,"Status":"incomplete","Errors":["SECRET_SENTINEL"],"Results":[{"Engine":"factor","StrategyID":"momentum","Decisions":3}]}`)
	escape := t.TempDir()
	if err := os.Symlink(filepath.Join(left, "detail.json"), filepath.Join(escape, "detail.json")); err != nil {
		t.Fatal(err)
	}
	_, cfg := factorfx.FactorYAMLFixture(t)
	exprDir := t.TempDir()
	write(exprDir, "formula.yml", "schema_version: 1\ntimeframe: 1h\nbindings:\n  kline: {source: kline, timeframe: 1h}\noutputs:\n  momentum: 'cs.zscore(ts.return(kline.close, 3))'\n")
	marketConfig := filepath.Join(t.TempDir(), "config.yml")
	write(filepath.Dir(marketConfig), "config.yml", "database: {url: 'postgresql://user:SECRET_SENTINEL@127.0.0.1:1/test', db_type: postgres}\n")
	marker := filepath.Join(t.TempDir(), "unexpected")
	injection := "1; touch " + marker
	taskDir := filepath.Join(t.TempDir(), "space #")
	if err := os.Mkdir(taskDir, 0700); err != nil {
		t.Fatal(err)
	}
	task := createJSONQueryTask(t, taskDir)
	for _, tc := range []struct {
		name     string
		args     []string
		code     int
		contains string
	}{
		{"version", []string{"version", "--json"}, 0, `"bt_feature_level"`},
		{"doctor", []string{"tool", "doctor", "--json", "--datadir", taskDir}, 0, `"data_dir":"present"`},
		{"strat alias", []string{"tool", "list_strats", "--json", "--prefix", "no_matches"}, 0, `"data":[]`},
		{"series", []string{"series", "list", "--json"}, 0, `"data":[`},
		{"compare", []string{"tool", "compare-backtests", "--json", left, left}, 0, `"equal":true`},
		{"different", []string{"tool", "compare-backtests", "--json", left, right}, 1, `"difference"`},
		{"invalid report", []string{"tool", "compare-backtests", "--json", left, escape}, 2, `"invalid_artifact"`},
		{"report", []string{"tool", "backtest-summary", "--json", left}, 0, `"sharpe_ratio":null`},
		{"unified", []string{"tool", "backtest-summary", "--json", unified}, 0, `"strategyId":"momentum"`},
		{"report symlink escape", []string{"tool", "backtest-summary", "--json", escape}, 2, `"invalid_artifact"`},
		{"static config", []string{"tool", "validate-config", "--json", "--no-default", "--config", cfg}, 0, `"data_not_checked"`},
		{"expression", []string{"explain", "--json", "--spec", filepath.Join(exprDir, "formula.yml")}, 0, `"warmup":3`},
		{"missing expression spec", []string{"validate", "--json"}, 2, `"invalid_arguments"`},
		{"option before json", []string{"version", "--unknown", "--json"}, 2, `"invalid_arguments"`},
		{"invalid json option", []string{"version", "--json=maybe"}, 2, `"invalid_arguments"`},
		{"unexpected positional", []string{"version", "--json", "SECRET_SENTINEL"}, 2, `"invalid_arguments"`},
		{"task status", []string{"tool", "task-status", "--json", "--datadir", taskDir, task}, 0, `"progress":0.25`},
		{"unknown task", []string{"tool", "task-status", "--json", "--datadir", taskDir, "999"}, 2, `"task_not_found"`},
		{"task injection", []string{"tool", "task-status", "--json", "--datadir", taskDir, injection}, 2, `"invalid_arguments"`},
		{"range injection", []string{"kline", "ranges", "--sid", injection, "--json"}, 2, `"invalid_arguments"`},
		{"market config traversal", []string{"tool", "symbols", "--json", "--no-default", "--datadir", taskDir, "--config", "$/../config.yml", "--exchange", "binance"}, 2, `"invalid_config"`},
		{"db-migrate DSN redaction", []string{"tool", "db-migrate", "--json", "--plan", "--no-default", "--config", marketConfig}, 2, `"database_unavailable"`},
		{"db-migrate exclusive modes", []string{"tool", "db-migrate", "--json", "--plan", "--apply", "--no-default", "--config", marketConfig}, 2, `"invalid_arguments"`},
		{"market DSN redaction", []string{"tool", "symbols", "--json", "--no-default", "--config", marketConfig, "--exchange", "binance"}, 2, `"database_unavailable"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stdout, stderr, code := runJSONQueryProcess(t, tc.args)
			var body struct {
				Version int
				Data    json.RawMessage
				Error   *cmdkit.QueryError
			}
			decodeErr := json.Unmarshal(stdout, &body)
			if decodeErr != nil || code != tc.code || body.Version != cmdkit.SchemaVersion ||
				(body.Error != nil) != (tc.code == 2) || (body.Data != nil) != (tc.code != 2) ||
				(len(stderr) != 0) != (tc.code == 2) || !bytes.Contains(stdout, []byte(tc.contains)) ||
				strings.Contains(string(stdout)+string(stderr), "SECRET_SENTINEL") {
				t.Fatalf("exit=%d stdout=%q stderr=%q decode=%v", code, stdout, stderr, decodeErr)
			}
		})
	}
	if _, err := os.Stat(marker); !os.IsNotExist(err) {
		t.Fatalf("unexpected shell output: %v", err)
	}
	stdout, stderr, code := runJSONQueryProcess(t, []string{"series", "list"})
	var legacy []struct {
		Name      string `json:"name"`
		TimeFrame string `json:"timeframe"`
	}
	if err := json.Unmarshal(stdout, &legacy); err != nil || code != 0 || len(stderr) != 0 || legacy == nil {
		t.Fatalf("legacy exit=%d stdout=%q stderr=%q decode=%v", code, stdout, stderr, err)
	}
}

func createJSONQueryTask(t *testing.T, dir string) string {
	t.Helper()
	// Initialize through the normal dev persistence path using an unadorned
	// filename, then move the fixture to exercise percent-encoded SQLite URIs.
	src := filepath.Join(t.TempDir(), "banpub.db")
	reg := sqlitex.NewRegistry()
	defer reg.Close()
	queries, conn, err := ormu.ConnAt(context.Background(), reg, src)
	if err != nil {
		t.Fatal(err)
	}
	task, insertErr := queries.AddTask(t.Context(), ormu.AddTaskParams{
		Mode: "backtest", Status: ormu.BtStatusRunning, Progress: 0.25,
		Args: "SECRET_SENTINEL", Config: "SECRET_SENTINEL", Note: "SECRET_SENTINEL",
	})
	conn.Close()
	if insertErr != nil {
		t.Fatal(insertErr)
	}
	if err := os.Rename(src, filepath.Join(dir, "banpub.db")); err != nil {
		t.Fatal(err)
	}
	return strconv.FormatInt(task.ID, 10)
}

func runJSONQueryProcess(t *testing.T, args []string) ([]byte, []byte, int) {
	t.Helper()
	cmd := exec.CommandContext(t.Context(), os.Args[0], append([]string{"-test.run=^TestJSONQueryProcess$", "--"}, args...)...)
	cmd.Env = append(os.Environ(), "BANBOT_TEST_JSON_QUERY=1")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	var exit *exec.ExitError
	if errors.As(err, &exit) {
		return out, stderr.Bytes(), exit.ExitCode()
	}
	if err != nil {
		t.Fatal(err)
	}
	return out, stderr.Bytes(), 0
}
