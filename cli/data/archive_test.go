package data

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	fstore "github.com/banbox/banbot/factor/store"
	"github.com/banbox/banbot/orm"
	"github.com/spf13/cobra"
)

// archiveRoot is a root command holding only `data archive`, like the full tree does under `banbot data`.
func archiveRoot() *cobra.Command {
	root := &cobra.Command{Use: "banbot"}
	group := &cobra.Command{Use: "data"}
	group.AddCommand(NewArchive())
	root.AddCommand(group)
	return root
}

func realTempDir(t *testing.T) string {
	t.Helper()
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	return dir
}

func TestArchiveFreezesTypedAndNullValues(t *testing.T) {
	dir := t.TempDir()
	input, path := filepath.Join(dir, "input.jsonl"), filepath.Join(dir, "archive.gob")
	r := fstore.VersionRecord{Series: orm.DataSeries{Source: "custom", Sid: 1, TimeMS: 10, EndMS: 11, TimeFrame: "event", Values: map[string]any{"price": 100.0, "nullable": nil, "label": "x"}}, EventTime: 11, AvailableAt: 11, IngestedAt: 12, Revision: 1, SourceVersion: "v1"}
	raw, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if err = os.WriteFile(input, append(raw, '\n'), 0600); err != nil {
		t.Fatal(err)
	}
	root := archiveRoot()
	var out bytes.Buffer
	root.SetOut(&out)
	root.SetArgs([]string{"data", "archive", "--input", input, "--out", path, "--max-records", "1"})
	if err = root.Execute(); err != nil {
		t.Fatal(err)
	}
	store, err := fstore.OpenVersionStore(path, 1)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := store.Records()
	if err != nil || len(rows) != 1 || rows[0].Series.Values["price"] != 100.0 || rows[0].Series.Values["nullable"] != nil {
		t.Fatalf("typed/null archive lost: %+v %v", rows, err)
	}
}

func TestArchiveSchemaPreservesLargeIntegerAndRejectsLoss(t *testing.T) {
	dir := realTempDir(t)
	input := filepath.Join(dir, "rows.jsonl")
	archive := filepath.Join(dir, "archive.gob")
	schema := filepath.Join(dir, "schema.yml")
	raw := []byte(`{"Series":{"Source":"event","Sid":1,"TimeMS":10,"EndMS":11,"TimeFrame":"event","Values":{"big":9007199254740993,"unsigned":18446744073709551615,"i32":42,"price":100,"label":"x","flag":true,"nullable":null,"nested":{"count":9007199254740993}}},"EventTime":11,"Revision":1,"AvailableAt":11,"IngestedAt":11,"SourceVersion":"v1"}`)
	if err := os.WriteFile(input, raw, 0600); err != nil {
		t.Fatal(err)
	}
	cmd := archiveRoot()
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetArgs([]string{"data", "archive", "--input", input, "--out", archive})
	if err := cmd.Execute(); err == nil || !strings.Contains(err.Error(), "schema") {
		t.Fatalf("lossy JSON integer accepted: %v", err)
	}
	if _, err := os.Stat(archive); !os.IsNotExist(err) {
		t.Fatal("failed conversion published archive")
	}
	if err := os.WriteFile(schema, []byte("event:\n  big: int64\n  unsigned: uint64\n  i32: int32\n  price: float64\n  label: string\n  flag: bool\n  nullable: string\n  nested: json\n"), 0600); err != nil {
		t.Fatal(err)
	}
	cmd = archiveRoot()
	cmd.SetOut(&bytes.Buffer{})
	cmd.SetArgs([]string{"data", "archive", "--input", input, "--out", archive, "--schema", schema})
	if err := cmd.Execute(); err != nil {
		t.Fatal(err)
	}
	store, err := fstore.OpenVersionStore(archive, 1)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := store.Records()
	if err != nil {
		t.Fatal(err)
	}
	values := rows[0].Series.Values
	if values["big"] != int64(9007199254740993) || values["unsigned"] != uint64(18446744073709551615) || values["i32"] != int32(42) || values["price"] != float64(100) || values["nullable"] != nil || values["nested"].(map[string]any)["count"] != int64(9007199254740993) {
		t.Fatalf("raw concrete types changed: %+v", values)
	}
	if _, exists := values["missing"]; exists {
		t.Fatal("missing became NULL")
	}
}
