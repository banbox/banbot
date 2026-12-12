package report

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	workspacetask "github.com/banbox/banbot/web/workspace/task"
)

func asArgError(err error, target **ArgError) bool { return errors.As(err, target) }

func TestReportDirsBoundariesAndCancellation(t *testing.T) {
	l := Layout{BacktestDir: t.TempDir()}
	task := &ormu.Task{Path: "task", Info: `{"separate":true,"reportPaths":["task/policy_1","policy_2"]}`}
	dirs, err := l.ReportDirs(task)
	if err != nil || len(dirs) != 2 || dirs[0] != filepath.Join(l.BacktestDir, "task", "policy_1") || dirs[1] != filepath.Join(l.BacktestDir, "task", "policy_2") {
		t.Fatalf("dirs = %v, %v", dirs, err)
	}
	for _, info := range []string{`{"separate":true,"reportPaths":["../outside"]}`, `{"separate":true,"reportPaths":["task/../../outside"]}`, `{"separate":true,"reportPaths":["/abs"]}`} {
		if _, err := l.ReportDirs(&ormu.Task{Path: "task", Info: info}); err == nil {
			t.Fatalf("ReportDirs accepted %s", info)
		}
	}
	if _, err := l.ReportDirs(&ormu.Task{Path: "task", Status: workspacetask.StatusCancelled}); !errors.Is(err, ErrCancelled) {
		t.Fatalf("cancelled task error = %v", err)
	}
	for _, path := range []string{"", "..", "../x", "/abs", "a/../.."} {
		if _, err := l.BaseDir(&ormu.Task{Path: path}); err == nil {
			t.Fatalf("BaseDir accepted %q", path)
		}
	}
}

func TestFilePathAndResolveRootRejectEscapes(t *testing.T) {
	dir := t.TempDir()
	if _, err := FilePath(dir, "../outside.txt"); err == nil {
		t.Fatal("FilePath accepted a path outside the report directory")
	}
	if got, err := FilePath(dir, "strat_a/main.py"); err != nil || got != filepath.Join(dir, "strat_a", "main.py") {
		t.Fatalf("FilePath = %q, %v", got, err)
	}
	for _, path := range []string{"", ".", "..", "../x", "/abs"} {
		if _, err := ResolveRoot(dir, path); err == nil {
			t.Fatalf("ResolveRoot accepted unsafe path %q", path)
		}
	}
}

func TestFirstDirPicksTheDirectoryWithTheMarker(t *testing.T) {
	a, b := t.TempDir(), t.TempDir()
	if err := os.WriteFile(filepath.Join(b, "detail.json"), nil, 0600); err != nil {
		t.Fatal(err)
	}
	if got := FirstDir([]string{a, b}, "detail.json"); got != b {
		t.Fatalf("FirstDir = %q, want %q", got, b)
	}
	if got := FirstDir([]string{a, b}, "missing"); got != a {
		t.Fatalf("FirstDir fallback = %q", got)
	}
	if FirstDir(nil, "x") != "" {
		t.Fatal("FirstDir of nothing")
	}
}
