package tool

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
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
