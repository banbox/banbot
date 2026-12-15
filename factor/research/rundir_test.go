package research

import (
	"encoding/json"
	"errors"
	"io/fs"
	"testing"
	"testing/fstest"
)

func TestBuildRunManifestIndexesPresentArtifacts(t *testing.T) {
	source := fstest.MapFS{
		"run.json": {}, "events.jsonl": {}, "config.yml": {}, "resolved.json": {},
		"strategy-2.json": {}, "strategy-1.json": {}, "strategy-x.json": {}, "notes.txt": {},
		"account-main/chunk-000001.gob": {}, "cache/x": {},
		RunManifestFile: {Data: []byte("old")},
	}
	manifest, err := BuildRunManifest(source, "research", "complete", 2)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	const want = `{
  "schema_version": 1,
  "kind": "factor_run",
  "command": "research",
  "status": "complete",
  "strategies": 2,
  "artifacts": [
    {
      "role": "config",
      "path": "config.yml"
    },
    {
      "role": "resolved_config",
      "path": "resolved.json"
    },
    {
      "role": "events",
      "path": "events.jsonl"
    },
    {
      "role": "result",
      "path": "run.json"
    },
    {
      "role": "strategy",
      "path": "strategy-1.json"
    },
    {
      "role": "strategy",
      "path": "strategy-2.json"
    },
    {
      "role": "account",
      "path": "account-main"
    }
  ]
}`
	if string(raw) != want {
		t.Fatalf("manifest JSON changed:\n%s", raw)
	}
	empty, _ := BuildRunManifest(fstest.MapFS{"x": {}}, "backtest", "incomplete", 0)
	if raw, _ := json.Marshal(empty.Artifacts); string(raw) != "[]" {
		t.Fatalf("no artifacts must encode as [], got %s", raw)
	}
}

func TestReadRunManifestRoundTripAndRefusals(t *testing.T) {
	good := RunManifest{SchemaVersion: 1, Kind: RunDirKind, Command: "backtest", Status: "complete", Artifacts: []RunArtifact{{Role: RoleEvents, Path: "events.jsonl"}}}
	put := func(m RunManifest) fstest.MapFS {
		raw, _ := json.Marshal(m)
		return fstest.MapFS{RunManifestFile: {Data: raw}, "events.jsonl": {Data: []byte("{}\n")}}
	}
	got, err := ReadRunManifest(put(good))
	if err != nil || got.Command != "backtest" || got.Find(RoleEvents) != "events.jsonl" || got.Find(RoleResult) != "" {
		t.Fatalf("round trip: %+v %v", got, err)
	}
	for name, mutate := range map[string]func(*RunManifest){
		"version":  func(m *RunManifest) { m.SchemaVersion = 2 },
		"zero":     func(m *RunManifest) { m.SchemaVersion = 0 },
		"kind":     func(m *RunManifest) { m.Kind = "x" },
		"parent":   func(m *RunManifest) { m.Artifacts = []RunArtifact{{Role: RoleEvents, Path: "../e.jsonl"}} },
		"absolute": func(m *RunManifest) { m.Artifacts = []RunArtifact{{Role: RoleEvents, Path: "/etc/passwd"}} },
		"dot":      func(m *RunManifest) { m.Artifacts = []RunArtifact{{Role: RoleEvents, Path: "."}} },
		"unclean":  func(m *RunManifest) { m.Artifacts = []RunArtifact{{Role: RoleEvents, Path: "a/../events.jsonl"}} },
	} {
		m := good
		mutate(&m)
		if _, err := ReadRunManifest(put(m)); !errors.Is(err, ErrBadRunManifest) {
			t.Fatalf("%s: err = %v", name, err)
		}
	}
	if _, err := ReadRunManifest(fstest.MapFS{RunManifestFile: {Data: []byte("{")}}); !errors.Is(err, ErrBadRunManifest) {
		t.Fatalf("corrupt: %v", err)
	}
	if _, err := ReadRunManifest(fstest.MapFS{}); !errors.Is(err, ErrNoRunManifest) {
		t.Fatalf("missing: %v", err)
	}
}

func TestOpenRunEventsFallsBackWithoutManifest(t *testing.T) {
	for _, name := range []string{"events.jsonl", "run/events.jsonl"} {
		file, err := OpenRunEvents(fstest.MapFS{name: {Data: []byte("x")}})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		file.Close()
	}
	if _, err := OpenRunEvents(fstest.MapFS{}); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("empty dir: %v", err)
	}
}
