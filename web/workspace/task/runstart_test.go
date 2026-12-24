package task

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
)

func TestRunStartIsRecordedWhenATaskStartsRunning(t *testing.T) {
	ctx := context.Background()
	qu, conn, openErr := ormu.ConnAt(ctx, testReg(t), filepath.Join(t.TempDir(), "banpub.db"))
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer conn.Close()
	if err := EnsureStatusLog(ctx, conn.DB); err != nil {
		t.Fatal(err)
	}
	row, err := qu.AddTask(ctx, ormu.AddTaskParams{Mode: ModeBacktest, Status: ormu.BtStatusInit, CreateAt: 1})
	if err != nil {
		t.Fatal(err)
	}
	if ms, err := RunStart(ctx, conn.DB, row.ID); err != nil || ms != 0 {
		t.Fatalf("queued: %d %v", ms, err)
	}
	if _, err := conn.DB.ExecContext(ctx, `UPDATE task SET status=? WHERE id=?`, ormu.BtStatusRunning, row.ID); err != nil {
		t.Fatal(err)
	}
	if ms, err := RunStart(ctx, conn.DB, row.ID); err != nil || ms <= 1 {
		t.Fatalf("running: %d %v", ms, err)
	}
}
