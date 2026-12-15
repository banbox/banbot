package tool

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	"github.com/banbox/banbot/config"
	"testing"

	"github.com/banbox/banbot/cli/cmdkit"
)

// writeMigrateProject lays out an old project: two strategy sources (one with a site that needs a human), an old
// backtest configuration and an unrelated YAML file that must be left alone.
func writeMigrateProject(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	read := func(path string) []byte {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		return raw
	}
	put := func(name string, body []byte) {
		path := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	put("strats/demo.go", read("../../strat/migrate/testdata/old/ma/demo.go.txt"))
	put("strats/websocket.go", read("../../strat/migrate/testdata/old/ma/websocket.go.txt"))
	put("backtest.yml", read("testdata/migrate_project/backtest.yml"))
	put("docker-compose.yml", read("testdata/migrate_project/docker-compose.yml"))
	return dir
}

func runMigrate(t *testing.T, args ...string) (stdout, stderr []byte, exit int) {
	t.Helper()
	cmd := NewMigrateStrategy()
	cmd.SilenceUsage, cmd.SilenceErrors = true, true
	var so, se bytes.Buffer
	cmd.SetOut(&so)
	cmd.SetErr(&se)
	cmd.SetArgs(args)
	err := cmd.Execute()
	var q cmdkit.QueryExit
	var e cmdkit.ExitError
	switch {
	case err == nil:
	case errors.As(err, &q):
		exit = q.Code
	case errors.As(err, &e):
		exit = e.Code
	default:
		t.Fatalf("%v: %v", args, err)
	}
	return so.Bytes(), se.Bytes(), exit
}

type migrateEnvelope struct {
	Version int             `json:"version"`
	Data    json.RawMessage `json:"data"`
}

func decodeReport(t *testing.T, raw []byte) (*MigrationReport, json.RawMessage) {
	t.Helper()
	var env migrateEnvelope
	if err := json.Unmarshal(raw, &env); err != nil || env.Version != 1 {
		t.Fatalf("bad envelope: %v %s", err, raw)
	}
	var rep MigrationReport
	if err := json.Unmarshal(env.Data, &rep); err != nil {
		t.Fatal(err)
	}
	return &rep, env.Data
}

// The JSON report of one run over a project (sources and a configuration): the shape is a contract, the
// converted files are the real outputs, and a second run over them changes nothing.
func TestMigrateStrategyBatchJSONGolden(t *testing.T) {
	dir := writeMigrateProject(t)
	before := map[string][]byte{}
	for _, name := range []string{"strats/demo.go", "backtest.yml", "docker-compose.yml"} {
		before[name], _ = os.ReadFile(filepath.Join(dir, name))
	}
	// --dry-run writes nothing and exits 1 (the websocket handlers need a human)
	raw, _, exit := runMigrate(t, "--json", "--dry-run", dir)
	if exit != 1 {
		t.Fatalf("exit %d, want 1 (manual sites)", exit)
	}
	for name, want := range before {
		if got, _ := os.ReadFile(filepath.Join(dir, name)); !bytes.Equal(got, want) {
			t.Fatalf("--dry-run wrote %s", name)
		}
	}
	rep, data := decodeReport(t, raw)
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, data, "", "  "); err != nil {
		t.Fatal(err)
	}
	pretty.WriteByte('\n')
	const golden = "testdata/migrate_strategy.golden.json"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(golden, pretty.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(golden)
	if err != nil || !bytes.Equal(pretty.Bytes(), want) {
		t.Fatalf("migrate-strategy JSON changed (UPDATE_GOLDEN=1 regenerates; bump MigrationSchemaVersion for a breaking change): %v\n%s", err, pretty.Bytes())
	}
	if rep.Summary.Files != 3 || !rep.NeedsManual {
		t.Fatalf("summary: %+v", rep.Summary)
	}
	statuses := map[string]string{}
	for _, f := range rep.Files {
		statuses[f.Path] = f.Status
	}
	if statuses["backtest.yml"] != StatusConverted || statuses["strats/demo.go"] != StatusConverted || statuses["strats/websocket.go"] != StatusConvertedManual || statuses["docker-compose.yml"] != "" {
		t.Fatalf("statuses: %v", statuses)
	}
	// a real run converts in place
	_, _, exit = runMigrate(t, "--json", dir)
	if exit != 1 {
		t.Fatalf("exit %d, want 1", exit)
	}
	cfg, _ := os.ReadFile(filepath.Join(dir, "backtest.yml"))
	for _, want := range []string{"markets:", "base_currency: USDT", "run_timeframes: [15m]", "bt_compat: v0.9"} {
		if !strings.Contains(string(cfg), want) {
			t.Fatalf("converted configuration lacks %q:\n%s", want, cfg)
		}
	}
	for _, gone := range []string{"exchange:", "stake_currency", "kline_source", "bt_legacy_wallet_price"} {
		if strings.Contains(string(cfg), gone) {
			t.Fatalf("converted configuration still has %q:\n%s", gone, cfg)
		}
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "docker-compose.yml")); !bytes.Equal(got, before["docker-compose.yml"]) {
		t.Fatal("an unrelated YAML file was rewritten")
	}
	// idempotent: a second run rewrites nothing
	snapshot := map[string][]byte{}
	for _, name := range []string{"strats/demo.go", "strats/websocket.go", "backtest.yml"} {
		snapshot[name], _ = os.ReadFile(filepath.Join(dir, name))
	}
	raw, _, _ = runMigrate(t, "--json", dir)
	rep2, _ := decodeReport(t, raw)
	for _, f := range rep2.Files {
		if f.Status == StatusConverted {
			t.Fatalf("second run converted %s again", f.Path)
		}
	}
	for name, want := range snapshot {
		if got, _ := os.ReadFile(filepath.Join(dir, name)); !bytes.Equal(got, want) {
			t.Fatalf("second run changed %s", name)
		}
	}
}

// --out leaves the inputs untouched and writes the converted tree; the exit status is 0 when nothing needs a human.
func TestMigrateStrategyOutDir(t *testing.T) {
	dir := writeMigrateProject(t)
	if err := os.Remove(filepath.Join(dir, "strats/websocket.go")); err != nil {
		t.Fatal(err)
	}
	orig, _ := os.ReadFile(filepath.Join(dir, "backtest.yml"))
	out := filepath.Join(t.TempDir(), "new")
	_, _, exit := runMigrate(t, "--json", "--out", out, dir)
	if exit != 0 {
		t.Fatalf("exit %d, want 0", exit)
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "backtest.yml")); !bytes.Equal(got, orig) {
		t.Fatal("--out modified the input")
	}
	for _, name := range []string{"strats/demo.go", "backtest.yml"} {
		if _, err := os.Stat(filepath.Join(out, name)); err != nil {
			t.Fatalf("missing %s in the output tree: %v", name, err)
		}
	}
	if _, err := os.Stat(filepath.Join(out, "docker-compose.yml")); err == nil {
		t.Fatal("an unrelated YAML file was copied")
	}
	// --bt-compat never keeps the current defaults
	out2 := filepath.Join(t.TempDir(), "never")
	if _, _, exit = runMigrate(t, "--json", "--bt-compat", "never", "--out", out2, dir); exit != 0 {
		t.Fatalf("exit %d", exit)
	}
	if cfg, _ := os.ReadFile(filepath.Join(out2, "backtest.yml")); strings.Contains(string(cfg), "bt_compat") {
		t.Fatalf("--bt-compat never still added the preset:\n%s", cfg)
	}
}

// A file that does not parse is listed as failed, the others are still converted, and the exit status is 1.
func TestMigrateStrategyPartialFailure(t *testing.T) {
	dir := t.TempDir()
	good := "package p\n\nimport \"github.com/banbox/banbot/strat\"\n\nfunc f(s *strat.StratJob) { _ = s.Symbol }\n"
	for name, body := range map[string]string{"bad.go": "package p\nfunc (", "good.go": good} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	raw, _, exit := runMigrate(t, "--json", dir)
	if exit != 1 {
		t.Fatalf("exit %d, want 1", exit)
	}
	rep, _ := decodeReport(t, raw)
	if rep.Summary.Failed != 1 || rep.Summary.Converted != 1 || rep.Files[0].Path != "bad.go" || rep.Files[0].Status != StatusFailed {
		t.Fatalf("report: %+v", rep.Summary)
	}
	if err := os.WriteFile(filepath.Join(dir, "good.go"), []byte(good), 0o644); err != nil {
		t.Fatal(err)
	}
	stdout, stderr, exit := runMigrate(t, dir)
	if exit != 1 || !strings.Contains(string(stderr), "bad.go") || !strings.Contains(string(stdout), "good.go") {
		t.Fatalf("text output: exit %d\nstdout: %s\nstderr: %s", exit, stdout, stderr)
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "good.go")); !strings.Contains(string(b), "s.Ins") {
		t.Fatalf("good.go was not migrated:\n%s", b)
	}
}

// --diff prints a unified diff and writes nothing; a nonexistent path is an invalid argument.
func TestMigrateStrategyDiffAndArguments(t *testing.T) {
	dir := writeMigrateProject(t)
	orig, _ := os.ReadFile(filepath.Join(dir, "backtest.yml"))
	stdout, _, _ := runMigrate(t, "--diff", filepath.Join(dir, "backtest.yml"))
	text := string(stdout)
	for _, want := range []string{"--- a/backtest.yml", "+++ b/backtest.yml", "-exchange:", "+markets:", "+bt_compat: v0.9"} {
		if !strings.Contains(text, want) {
			t.Fatalf("diff lacks %q:\n%s", want, text)
		}
	}
	if got, _ := os.ReadFile(filepath.Join(dir, "backtest.yml")); !bytes.Equal(got, orig) {
		t.Fatal("--diff wrote the file")
	}
	if _, _, exit := runMigrate(t, "--json", filepath.Join(dir, "missing")); exit != 2 {
		t.Fatalf("missing path: exit %d, want 2", exit)
	}
	if _, _, exit := runMigrate(t, "--json", "--diff", dir); exit != 2 {
		t.Fatalf("--diff with --json: exit %d, want 2", exit)
	}
}

// Every key of the single removed-key table (config.UpgradeRemovedKeys, the table `tool config-upgrade` uses too) is
// removed from a configuration given to migrate-strategy and reported as a `key-removed` site; the table cannot grow
// a key this command does not convert.
func TestMigrateStrategyConvertsEveryRemovedKey(t *testing.T) {
	for path, reason := range config.UpgradeRemovedKeys {
		t.Run(path, func(t *testing.T) {
			segs := strings.Split(path, ".")
			concrete := make([]string, len(segs))
			for i, seg := range segs {
				concrete[i] = strings.ReplaceAll(strings.TrimSuffix(seg, "[]"), "*", "m")
			}
			// nested mapping: a: {b: {c: 1}}; a `[]` segment becomes a one-element list
			value := "1"
			for i := len(segs) - 1; i >= 0; i-- {
				if strings.HasSuffix(segs[i], "[]") {
					value = "{" + concrete[i] + ": [" + value + "]}"
				} else {
					value = "{" + concrete[i] + ": " + value + "}"
				}
			}
			dir := t.TempDir()
			file := filepath.Join(dir, "c.yml")
			// a top-level flow mapping line is a valid document body: key: value pairs only
			text := "time_start: '20240101'\ntime_end: '20240201'\n" + rootPair(concrete[0], value)
			if err := os.WriteFile(file, []byte(text), 0o644); err != nil {
				t.Fatal(err)
			}
			raw, _, _ := runMigrate(t, "--json", dir)
			rep, _ := decodeReport(t, raw)
			var found bool
			for _, f := range rep.Files {
				for _, site := range f.Sites {
					if site.Rule == "key-removed" && site.Reason == reason && strings.HasPrefix(site.Key, concrete[0]) {
						found = true
					}
				}
			}
			if !found {
				t.Fatalf("%s: no key-removed site with the table's reason in %s", path, raw)
			}
			out, _ := os.ReadFile(file)
			if strings.Contains(string(out), concrete[len(concrete)-1]+":") {
				t.Fatalf("%s: still in the converted file:\n%s", path, out)
			}
		})
	}
}

// rootPair renders `key: <value>` for the flow value built by the test above (the value's outermost mapping holds
// the first path segment).
func rootPair(first, value string) string {
	inner := strings.TrimSuffix(strings.TrimPrefix(value, "{"+first+": "), "}")
	return first + ": " + inner + "\n"
}

// A site's line is a line of the original file and new_line the line of the same site in the converted file: both
// lines name the referenced symbol, and the rewrite above the site makes them differ.
func TestMigrateStrategySiteLinesPointIntoBothFiles(t *testing.T) {
	dir := writeMigrateProject(t)
	outDir := filepath.Join(t.TempDir(), "converted")
	raw, _, exit := runMigrate(t, "--json", "--out", outDir, dir)
	if exit != 1 {
		t.Fatalf("exit %d, want 1 (manual sites)", exit)
	}
	rep, _ := decodeReport(t, raw)
	if rep.SchemaVersion != 4 {
		t.Fatalf("schema_version = %d", rep.SchemaVersion)
	}
	lineOf := func(path string, line int) string {
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(string(body), "\n")
		if line < 1 || line > len(lines) {
			t.Fatalf("%s has no line %d", path, line)
		}
		return lines[line-1]
	}
	checked := 0
	for _, f := range rep.Files {
		if f.Kind != KindStrategy {
			continue
		}
		for _, site := range f.Sites {
			symbol, _, _ := strings.Cut(site.Reason, " ")
			symbol = symbol[strings.LastIndex(symbol, "."):]
			if site.Rule != "outside-stable-set" {
				continue
			}
			before, after := lineOf(filepath.Join(dir, f.Path), site.Line), lineOf(filepath.Join(outDir, f.Path), site.NewLine)
			if site.NewLine == 0 || !strings.Contains(before, symbol) || !strings.Contains(after, symbol) {
				t.Fatalf("%s site %+v: original line %q, converted line %q", f.Path, site, before, after)
			}
			if site.Line == site.NewLine {
				t.Fatalf("%s: the rewrite above the site did not move it (line %d)", f.Path, site.Line)
			}
			checked++
		}
	}
	if checked == 0 {
		t.Fatal("no outside-stable-set site to check")
	}
}
