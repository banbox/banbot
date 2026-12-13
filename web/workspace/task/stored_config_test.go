package task

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCollectTaskReadsStoredConfigWithRemovedKeys(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "bt")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	files := map[string]string{
		"assets.html": "<html></html>", "detail.json": `{"orderNum": 3}`,
		"config.yml": "exchange: {name: binance}\nbogus_knob: 1\ntime_start: '20240101'\ntime_end: '20240201'\nrun_policy:\n  - {name: Demo}\n",
	}
	for name, body := range files {
		if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	task, err := CollectTask(root, "bt")
	if err != nil || task == nil || task.Strats != "Demo" {
		t.Fatalf("stored config with removed keys broke collection: %+v, %v", task, err)
	}
}
