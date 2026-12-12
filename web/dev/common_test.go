package dev

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/data"
	"github.com/banbox/banbot/orm/ormu"
)

const separateTestConfig = `name: separate-test
markets:
  crypto: {venue: binance, type: linear}
time_start: "2024-01-01"
time_end: "2024-01-02"
base_currency: USDT
stake_amount: 10
pairs: [BTC/USDT:USDT]
run_timeframes: [1m]
run_policy:
  - name: first
  - name: second
`

func newTestDevServer(dataDir string) *DevServer {
	return newDevServer(DevDeps{Data: &data.RuntimeDeps{
		Env: &rtenv.Env{Config: config.NewSnapshotWithDirs(nil, dataDir, "")},
	}})
}

func writeSeparateReport(t *testing.T, dir string, orderNum int) {
	t.Helper()
	if err := os.MkdirAll(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "config.yml"), []byte(separateTestConfig), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "assets.html"), []byte("<html></html>"), 0644); err != nil {
		t.Fatal(err)
	}
	detail, err := json.Marshal(map[string]any{"orderNum": orderNum})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "detail.json"), detail, 0644); err != nil {
		t.Fatal(err)
	}
}

func TestCollectBtTaskResultAggregatesSeparateReports(t *testing.T) {
	root := t.TempDir()
	taskDir := filepath.Join(root, "abc")
	if err := os.MkdirAll(taskDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(taskDir, "config.yml"), []byte(separateTestConfig), 0644); err != nil {
		t.Fatal(err)
	}
	writeSeparateReport(t, filepath.Join(taskDir, "policy_1"), 2)
	writeSeparateReport(t, filepath.Join(taskDir, "policy_2"), 3)

	task, err := collectBtTaskResult(root, "abc")
	if err != nil {
		t.Fatal(err)
	}
	if task == nil || task.Status != ormu.BtStatusDone || task.OrderNum != 5 || task.Path != "abc" {
		t.Fatalf("aggregate = %#v, want done task with five orders", task)
	}
	var info map[string]any
	if err := json.Unmarshal([]byte(task.Info), &info); err != nil {
		t.Fatal(err)
	}
	if info["separate"] != true || info["policyCount"] != float64(2) {
		t.Fatalf("aggregate info = %#v", info)
	}
}

func TestCollectBtTaskResultWaitsForMissingSeparateReport(t *testing.T) {
	root := t.TempDir()
	taskDir := filepath.Join(root, "abc")
	if err := os.MkdirAll(taskDir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(taskDir, "config.yml"), []byte(separateTestConfig), 0644); err != nil {
		t.Fatal(err)
	}
	writeSeparateReport(t, filepath.Join(taskDir, "policy_1"), 2)

	task, err := collectBtTaskResult(root, "abc")
	if err != nil {
		t.Fatal(err)
	}
	if task != nil {
		t.Fatalf("partial aggregate = %#v, want nil", task)
	}
}

func TestCollectBtTaskPreservesUlcerMetrics(t *testing.T) {
	for _, tc := range []struct {
		name    string
		metrics map[string]any
	}{
		{"valid", map[string]any{"ulcerIndex": 2.24, "ulcerPerformanceIndex": 1.41, "ulcerSource": "daily_equity"}},
		{"undefined", map[string]any{"ulcerIndex": 0.0, "ulcerPerformanceIndex": nil, "ulcerSource": "daily_equity"}},
		{"legacy", map[string]any{}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			dir := filepath.Join(root, "report")
			writeSeparateReport(t, dir, 2)
			detail, err := json.Marshal(tc.metrics)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, "detail.json"), detail, 0644); err != nil {
				t.Fatal(err)
			}
			task, err := collectBtTaskResult(root, "report")
			if err != nil || task == nil {
				t.Fatalf("collect: task=%v, error=%v", task, err)
			}
			var wire map[string]any
			payload, err := json.Marshal(task.ToMap())
			if err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(payload, &wire); err != nil {
				t.Fatal(err)
			}
			for _, key := range []string{"ulcerIndex", "ulcerPerformanceIndex", "ulcerSource"} {
				if wire[key] != tc.metrics[key] {
					t.Fatalf("%s = %v, want %v", key, wire[key], tc.metrics[key])
				}
			}
		})
	}
}

func TestPrepareBacktestConfigFilesUsesRequestPrivateCopies(t *testing.T) {
	server := newTestDevServer(t.TempDir())
	firstDir, firstPaths, err := server.prepareBacktestConfigFiles(
		map[string]string{"@config.yml": "name: first\n"}, []string{"@config.yml"})
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(firstDir)
	secondDir, secondPaths, err := server.prepareBacktestConfigFiles(
		map[string]string{"@config.yml": "name: second\n"}, []string{"@config.yml"})
	if err != nil {
		t.Fatal(err)
	}
	defer os.RemoveAll(secondDir)
	if firstDir == secondDir || len(firstPaths) != 1 || len(secondPaths) != 1 || firstPaths[0] == secondPaths[0] {
		t.Fatalf("temporary config paths are not isolated: %q/%q and %q/%q", firstDir, firstPaths, secondDir, secondPaths)
	}
	first, err := os.ReadFile(firstPaths[0])
	if err != nil {
		t.Fatal(err)
	}
	second, err := os.ReadFile(secondPaths[0])
	if err != nil {
		t.Fatal(err)
	}
	if string(first) != "name: first\n" || string(second) != "name: second\n" {
		t.Fatalf("private config contents = %q, %q", first, second)
	}
}

func TestBacktestConfigTempPathRejectsTraversal(t *testing.T) {
	for _, path := range []string{"@../config.yml", "../config.yml", "@"} {
		if _, err := backtestConfigTempPath(path); err == nil {
			t.Fatalf("backtestConfigTempPath(%q) accepted an unsafe path", path)
		}
	}
}

func TestPrepareBacktestConfigFilesRejectsBasenameCollision(t *testing.T) {
	firstDir := t.TempDir()
	secondDir := t.TempDir()
	firstPath := filepath.Join(firstDir, "config.yml")
	secondPath := filepath.Join(secondDir, "config.yml")
	if err := os.WriteFile(firstPath, []byte("name: first\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(secondPath, []byte("name: second\n"), 0644); err != nil {
		t.Fatal(err)
	}
	server := newTestDevServer(t.TempDir())
	if tempDir, paths, err := server.prepareBacktestConfigFiles(nil, []string{firstPath, secondPath}); err == nil {
		_ = os.RemoveAll(tempDir)
		t.Fatalf("basename collision was accepted with paths %q", paths)
	}
}
