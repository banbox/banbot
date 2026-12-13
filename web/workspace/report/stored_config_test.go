package report

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/config"
	ormu "github.com/banbox/banbot/orm/ormu"
)

// A snapshot written by an older build: a removed single-venue key and an unknown root key.
const storedSnapshot = "exchange: {name: binance}\nbogus_knob: 1\nbt_slippage_bps: 3\ntimerange: 20240101-20240201\nrun_policy:\n  - {name: Demo}\n"

func TestStoredSnapshotWithRemovedKeysStaysReadableInReports(t *testing.T) {
	task := &ormu.Task{ID: 7, Config: storedSnapshot, Strats: "Demo"}
	row := NewService(Deps{Layout: func() Layout { return Layout{} }, DataSource: func(*config.Config, any) map[string]any { return nil }}).CompareRow(task)
	warnings, _ := row.Inputs["configWarnings"].([]string)
	if len(warnings) < 2 || row.Inputs["fees"] == nil {
		t.Fatalf("compare lost the stored configuration: inputs=%v", row.Inputs)
	}
	values := map[string]any{}
	AppendMetadata(task, values)
	if engines, _ := values["engines"].([]string); len(engines) != 1 || engines[0] != "time_series" {
		t.Fatalf("task metadata engines = %v", values["engines"])
	}
}

func TestStoredUnifiedReportWithRemovedKeysStillCollects(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "task")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	run, _ := json.Marshal(Unified{Version: 1, Status: "complete"})
	for name, body := range map[string][]byte{"run.json": run, "config.yml": []byte(storedSnapshot)} {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	task, err := CollectUnifiedTask(root, "task")
	if err != nil && !strings.Contains(err.Error(), "results") {
		t.Fatalf("a stored config with removed keys must not fail collection: %v", err)
	}
	_ = task
}
