package tool

import (
	"bytes"
	"encoding/json"
	"errors"
	"github.com/banbox/banbot/cli/cmdkit"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestMigrateStrategyJSONGolden(t *testing.T) {
	dir := t.TempDir()
	src, err := os.ReadFile("../../strat/migrate/testdata/old/ma/demo.go.txt")
	if err != nil {
		t.Fatal(err)
	}
	ws, err := os.ReadFile("../../strat/migrate/testdata/old/ma/websocket.go.txt")
	if err != nil {
		t.Fatal(err)
	}
	for name, body := range map[string][]byte{"demo.go": src, "websocket.go": ws} {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	run := func(args ...string) []byte {
		cmd := NewMigrateStrategy()
		var stdout bytes.Buffer
		cmd.SetOut(&stdout)
		cmd.SetArgs(append(args, dir))
		if err := cmd.Execute(); err != nil {
			t.Fatal(err)
		}
		return stdout.Bytes()
	}
	raw := run("--json", "--dry-run")
	if after, _ := os.ReadFile(filepath.Join(dir, "demo.go")); !bytes.Equal(after, src) {
		t.Fatal("--dry-run wrote the file")
	}
	var env struct {
		Version int             `json:"version"`
		Data    json.RawMessage `json:"data"`
	}
	if err := json.Unmarshal(raw, &env); err != nil || env.Version != 1 {
		t.Fatalf("bad envelope: %v %s", err, raw)
	}
	var pretty bytes.Buffer
	if err := json.Indent(&pretty, env.Data, "", "  "); err != nil {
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
		t.Fatalf("migrate-strategy JSON changed (UPDATE_GOLDEN=1 regenerates): %v\n%s", err, pretty.Bytes())
	}
	// a real run rewrites, a second run finds nothing to do
	run("--json")
	if after, _ := os.ReadFile(filepath.Join(dir, "demo.go")); bytes.Equal(after, src) {
		t.Fatal("the run did not rewrite demo.go")
	}
	var again struct {
		Data struct {
			Changed int `json:"changed_files"`
		} `json:"data"`
	}
	if err := json.Unmarshal(run("--json"), &again); err != nil || again.Data.Changed != 0 {
		t.Fatalf("second run changed files: %v %+v", err, again)
	}
}

// A file that does not parse is listed under `failed`, the others are still migrated, and the exit status
// reports the partial failure after the result was written.
func TestMigrateStrategyPartialFailure(t *testing.T) {
	dir := t.TempDir()
	good := "package p\n\nimport \"github.com/banbox/banbot/strat\"\n\nfunc f(s *strat.StratJob) { _ = s.Symbol }\n"
	for name, body := range map[string]string{"bad.go": "package p\nfunc (", "good.go": good} {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, args := range [][]string{{"--json", dir}, {dir}} {
		cmd := NewMigrateStrategy()
		cmd.SilenceUsage = true
		var stdout, stderr bytes.Buffer
		cmd.SetOut(&stdout)
		cmd.SetErr(&stderr)
		cmd.SetArgs(args)
		err := cmd.Execute()
		var exit cmdkit.QueryExit
		if !errors.As(err, &exit) || exit.Code != 1 {
			t.Fatalf("%v: want exit status 1, got %v", args, err)
		}
		if args[0] == "--json" {
			var env struct {
				Data struct {
					Failed []struct{ Path, Error string } `json:"failed"`
					Files  []struct{ Path string }        `json:"files"`
				} `json:"data"`
			}
			if jerr := json.Unmarshal(stdout.Bytes(), &env); jerr != nil || len(env.Data.Failed) != 1 || env.Data.Failed[0].Path != "bad.go" || len(env.Data.Files) != 1 {
				t.Fatalf("bad report: %v %s", jerr, stdout.String())
			}
		} else if !strings.Contains(stderr.String(), "bad.go") {
			t.Fatalf("failure not printed: %s", stderr.String())
		}
	}
	if b, _ := os.ReadFile(filepath.Join(dir, "good.go")); !strings.Contains(string(b), "s.Ins") {
		t.Fatalf("good.go was not migrated:\n%s", b)
	}
}
