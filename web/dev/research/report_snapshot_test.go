package research

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/banbox/banbot/web/dev/common"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/web/workspace/report"
)

func TestReportSnapshots(t *testing.T) {
	s := newTestDevServer(t.TempDir())
	t.Cleanup(func() { s.Stop() })
	backtest := &ormu.Task{Path: "legacy", Info: `{"separate":true,"reportPaths":["policy_1"]}`}
	trial := &ormu.Task{Path: "run-fixture"}
	paths := []struct {
		name, dir string
		read      func() ([]byte, error)
	}{
		{"legacy backtest", filepath.Join(s.BacktestDir(), backtest.Path, "policy_1"), func() ([]byte, error) {
			value, err := peersOf(s).bt.BacktestSnapshot(backtest)
			return []byte(value), err
		}},
		{"optimization", filepath.Join(s.DataDir(), common.OptimizeMode, trial.Path), func() ([]byte, error) {
			return s.OptimizeSnapshot(trial)
		}},
	}
	for _, tc := range paths {
		t.Run(tc.name, func(t *testing.T) {
			if err := os.MkdirAll(tc.dir, 0700); err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(tc.dir, "config.yml")
			if err := os.WriteFile(path, []byte("name: fixture"), 0600); err != nil {
				t.Fatal(err)
			}
			if raw, err := tc.read(); err != nil || string(raw) != "name: fixture" {
				t.Fatalf("snapshot = %q, %v", raw, err)
			}
			if err := os.Truncate(path, report.SnapshotLimit+1); err != nil {
				t.Fatal(err)
			}
			if _, err := tc.read(); !errors.Is(err, report.ErrInvalidSnapshot) {
				t.Fatalf("oversized snapshot error = %v", err)
			}
			if err := os.Remove(path); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(tc.dir, "other.yml"), []byte("name: fixture"), 0600); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink("other.yml", path); err != nil {
				t.Fatal(err)
			}
			if _, err := tc.read(); !errors.Is(err, report.ErrInvalidSnapshot) {
				t.Fatalf("symlinked snapshot error = %v", err)
			}
			if err := os.Rename(tc.dir, tc.dir+"-saved"); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Base(tc.dir)+"-saved", tc.dir); err != nil {
				t.Fatal(err)
			}
			if _, err := tc.read(); !errors.Is(err, report.ErrInvalidSnapshot) {
				t.Fatalf("symlinked snapshot directory error = %v", err)
			}
		})
	}
	backtest.Config = strings.Repeat("x", report.SnapshotLimit+1)
	if _, err := peersOf(s).bt.BacktestSnapshot(backtest); !errors.Is(err, report.ErrInvalidSnapshot) {
		t.Fatalf("oversized stored snapshot error = %v", err)
	}
}
