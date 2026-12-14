package tool

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/entry"
	"github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/pkg/banio"
)

// shapeOf lists the key paths of a decoded JSON value with the JSON type of each leaf.
func shapeOf(prefix string, v any, out *[]string) {
	switch x := v.(type) {
	case map[string]any:
		for k, child := range x {
			shapeOf(prefix+"."+k, child, out)
		}
	case []any:
		*out = append(*out, prefix+" array")
	default:
		*out = append(*out, fmt.Sprintf("%s %T", prefix, x))
	}
}

func TestVersionJSONShapeGolden(t *testing.T) {
	raw, err := json.Marshal(Version())
	if err != nil {
		t.Fatal(err)
	}
	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		t.Fatal(err)
	}
	var shape []string
	shapeOf("", decoded, &shape)
	sort.Strings(shape)
	got := strings.Join(shape, "\n") + "\n"
	const path = "testdata/version_shape.golden"
	if os.Getenv("UPDATE_GOLDEN") == "1" {
		if err := os.WriteFile(path, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil || got != string(want) {
		t.Fatalf("version JSON shape changed (UPDATE_GOLDEN=1 regenerates): %v\n%s", err, got)
	}
}

func TestVersionReportsTheCompiledInConstants(t *testing.T) {
	v := Version()
	if v.SchemaVersion != VersionSchemaVersion || v.Version != core.Version || v.UIVersion != core.UIVersion ||
		v.BtFeatureLevel != core.BtFeatureLevel || v.WireVersion != int(banio.WireVersion) ||
		v.ExecSchema != entry.ExecSchemaVersion || v.GoVersion == "" {
		t.Fatalf("version = %+v", v)
	}
	for name, script := range map[string]struct {
		got MigrationScript
		ddl string
	}{"postgres": {v.Migrations.Postgres, storage.DdlPgMigrations}, "questdb": {v.Migrations.QuestDB, storage.DdlQdbMigrations}} {
		if len(script.got.Versions) == 0 || !slices.IsSorted(script.got.Versions) || script.got.Latest != script.got.Versions[len(script.got.Versions)-1] {
			t.Fatalf("%s migrations = %+v", name, script.got)
		}
		if strings.Count(script.ddl, "\n-- version ") < len(script.got.Versions)-1 {
			t.Fatalf("%s: the script has more sections than reported", name)
		}
	}
}

func TestVersionCommandJSONNeedsNoDatabase(t *testing.T) {
	cmd := NewVersion()
	var out bytes.Buffer
	cmd.SetOut(&out)
	cmd.SetArgs([]string{"--json"})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	var envelope struct {
		Version int
		Data    VersionInfo
	}
	if json.Unmarshal(out.Bytes(), &envelope) != nil || envelope.Version != 1 || envelope.Data.Version != core.Version {
		t.Fatalf("out = %s", out.String())
	}
	text := NewVersion()
	out.Reset()
	text.SetOut(&out)
	text.SetArgs(nil)
	if err := text.Execute(); err != nil || out.String() != "banbot "+core.Version+"\n" {
		t.Fatalf("text = %q err=%v", out.String(), err)
	}
}
