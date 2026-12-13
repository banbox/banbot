package task

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
)

func TestListCenterPagesNewestFirstAndRedacts(t *testing.T) {
	qu, conn, openErr := ormu.ConnAt(context.Background(), testReg(t), filepath.Join(t.TempDir(), "banpub.db"))
	if openErr != nil {
		t.Fatal(openErr)
	}
	var err error
	defer conn.Close()
	ctx := context.Background()
	for _, p := range []ormu.AddTaskParams{
		{Mode: ModeBacktest, Status: ormu.BtStatusDone, Pairs: "BTC/USDT token=secret123"},
		{Mode: ModeBuild, Status: ormu.BtStatusRunning},
		{Mode: "unrelated", Status: ormu.BtStatusDone},
		{Mode: ModeBacktest, Status: ormu.BtStatusFail},
	} {
		if _, addErr := qu.AddTask(ctx, p); addErr != nil {
			t.Fatal(addErr)
		}
	}
	rows, err := ListCenter(ctx, conn.DB, ListQuery{Limit: 10})
	if err != nil || len(rows) != 3 || rows[0].Stage != "failed" || rows[2].ID >= rows[0].ID {
		t.Fatalf("rows = %+v, %v", rows, err)
	}
	if rows[2].Pairs != "BTC/USDT token=[redacted]" {
		t.Fatalf("pairs not redacted: %q", rows[2].Pairs)
	}
	next, err := ListCenter(ctx, conn.DB, ListQuery{Mode: ModeBacktest, Before: rows[0].ID, Limit: 10})
	if err != nil || len(next) != 1 || next[0].Mode != ModeBacktest {
		t.Fatalf("filtered page = %+v, %v", next, err)
	}
	if byStatus, _ := ListCenter(ctx, conn.DB, ListQuery{Status: ormu.BtStatusRunning, Limit: 10}); len(byStatus) != 1 || byStatus[0].Mode != ModeBuild {
		t.Fatalf("by status = %+v", byStatus)
	}
}

func TestSubmissionIsIdempotentAndRejectsReusedKeys(t *testing.T) {
	qu, conn, openErr := ormu.ConnAt(context.Background(), testReg(t), filepath.Join(t.TempDir(), "banpub.db"))
	if openErr != nil {
		t.Fatal(openErr)
	}
	var err error
	defer conn.Close()
	ctx := context.Background()
	first := NewSubmission(ModeBacktest, "k", []byte(`{"a":1}`))
	tx, err := first.Begin(ctx, conn.DB)
	if err != nil {
		t.Fatal(err)
	}
	if previous, err := first.Lookup(ctx, tx); err != nil || previous != nil {
		t.Fatalf("new key = %v, %v", previous, err)
	}
	task, addErr := ormu.New(tx).AddTask(ctx, ormu.AddTaskParams{Mode: ModeBacktest})
	if addErr != nil {
		t.Fatal(addErr)
	}
	if err := first.Finish(ctx, tx, task.ID); err != nil {
		t.Fatal(err)
	}
	replay := NewSubmission(ModeBacktest, "k", []byte(`{"a":1}`))
	tx, err = replay.Begin(ctx, conn.DB)
	if err != nil {
		t.Fatal(err)
	}
	if previous, err := replay.Lookup(ctx, tx); err != nil || previous == nil || previous.ID != task.ID {
		t.Fatalf("replay = %v, %v", previous, err)
	}
	_ = tx.Rollback()
	other := NewSubmission(ModeBacktest, "k", []byte(`{"a":2}`))
	tx, err = other.Begin(ctx, conn.DB)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.Lookup(ctx, tx); !errors.Is(err, ErrKeyReused) {
		t.Fatalf("reused key = %v", err)
	}
	_ = tx.Rollback()
	if err := qu.DelTasks(ctx, []int64{task.ID}); err != nil {
		t.Fatal(err)
	}
	tx, err = replay.Begin(ctx, conn.DB)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err := replay.Lookup(ctx, tx); !errors.Is(err, ErrOriginalRemoved) {
		t.Fatalf("removed original = %v", err)
	}
}

func TestReportDirsRejectsCancelledAndEscapes(t *testing.T) {
	root := t.TempDir()
	if _, err := ReportDirs(root, &ormu.Task{Path: "a", Status: StatusCancelled}); !errors.Is(err, ErrCancelled) {
		t.Fatalf("cancelled = %v", err)
	}
	for _, path := range []string{"", "../x", "/abs"} {
		if _, err := BaseDir(root, &ormu.Task{Path: path}); err == nil {
			t.Fatalf("BaseDir accepted %q", path)
		}
	}
	dirs, err := ReportDirs(root, &ormu.Task{Path: "t", Info: `{"separate":true,"reportPaths":["t/policy_1","policy_2"]}`})
	if err != nil || len(dirs) != 2 || dirs[0] != filepath.Join(root, "t", "policy_1") || dirs[1] != filepath.Join(root, "t", "policy_2") {
		t.Fatalf("dirs = %v, %v", dirs, err)
	}
	if _, err := ReportDirs(root, &ormu.Task{Path: "t", Info: `{"separate":true,"reportPaths":["../out"]}`}); err == nil {
		t.Fatal("escaping report path accepted")
	}
}

func TestBuildInfoFinishAndArtifact(t *testing.T) {
	dir, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	out := filepath.Join(dir, "bot")
	if err := os.WriteFile(out, []byte("binary"), 0o700); err != nil {
		t.Fatal(err)
	}
	info := &BuildInfo{BuildSummary: BuildSummary{OS: "linux", Arch: "arm64", Name: "bot"}}
	if status := info.Finish([]byte("log token=abc"), out, nil); status != ormu.BtStatusDone || !info.Artifact || info.Size != 6 || info.Log != "log token=[redacted]" {
		t.Fatalf("finish = %+v", info)
	}
	file, openErr := info.OpenArtifact(dir, out)
	if openErr != nil {
		t.Fatal(openErr)
	}
	file.Close()
	if err := os.WriteFile(out, []byte("changed!"), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := info.OpenArtifact(dir, out); !errors.Is(err, ErrArtifactGone) {
		t.Fatalf("changed artifact opened: %v", err)
	}
	failed := &BuildInfo{}
	if status := failed.Finish(nil, out, errors.New("boom password=x")); status != ormu.BtStatusFail || failed.Artifact || failed.Error != "boom password=[redacted]" {
		t.Fatalf("failed = %+v", failed)
	}
}

func TestMaintenanceDetails(t *testing.T) {
	params, details := NewMaintenance(MaintenanceSpec{Import: true, Market: "crypto", Venue: "binance", Folder: "/data/in/archive",
		Pairs: []string{"BTC/USDT", "ETH/USDT"}, Periods: []string{"1m"}, StartMS: 1, EndMS: 2})
	if params.Mode != ModeImport || params.Pairs != "BTC/USDT,ETH/USDT" || details.Archive != "archive" || details.Stage != "preparing" {
		t.Fatalf("params = %+v details = %+v", params, details)
	}
	for range 12 {
		details.AddEvent("downloading")
	}
	for _, event := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"} {
		details.AddEvent(event)
	}
	if len(details.Events) != 8 || details.Events[7] != "i" {
		t.Fatalf("events = %v", details.Events)
	}
	legacy := MaintenanceOf(&ormu.Task{Mode: ModeDownload, Status: ormu.BtStatusRunning, CreateAt: 5})
	if legacy.Stage != MaintenanceDownloading || legacy.UpdatedAt != 5 {
		t.Fatalf("legacy = %+v", legacy)
	}
	interrupted := MaintenanceOf(&ormu.Task{Mode: ModeImport, Status: StatusInterrupted, Info: params.Info})
	if interrupted.Events[len(interrupted.Events)-1] != "interrupted" {
		t.Fatalf("interrupted = %+v", interrupted)
	}
	if MaintenanceOf(&ormu.Task{Mode: ModeBacktest}) != nil {
		t.Fatal("non-maintenance row decoded")
	}
	if code, _ := MaintenanceFailure(ModeImport, 0); code != "unknown" {
		t.Fatalf("code = %q", code)
	}
}
