package opt

import (
	"bufio"
	"os"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
)

func TestBacktestLifecycleWritesObservedEvents(t *testing.T) {
	dir := t.TempDir()
	sidecar, err := newBacktestLifecycle(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sidecar.finish(false) })
	order := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 1},
		Enter:  &ormo.ExOrder{CreateAt: 10},
	}
	sidecar.observe("test", order, strat.OdChgEnter)
	order.Enter.Filled, order.Enter.UpdateAt = 2, 20
	sidecar.observe("test", order, strat.OdChgEnterFill)
	split := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 2, Status: ormo.InOutStatusFullExit, ExitAt: 40},
		Enter:  &ormo.ExOrder{Filled: 1, CreateAt: 10, UpdateAt: 20},
		Exit:   &ormo.ExOrder{CreateAt: 30, UpdateAt: 30},
	}
	sidecar.observe("test", split, strat.OdChgExit)
	split.Exit.Filled, split.Exit.CreateAt, split.Exit.UpdateAt = 1, 40, 40
	sidecar.observe("test", split, strat.OdChgExitFill)
	unfilled := &ormo.InOutOrder{
		IOrder: &ormo.IOrder{ID: 3, Status: ormo.InOutStatusDelete},
		Exit:   &ormo.ExOrder{CreateAt: 70, UpdateAt: 70},
	}
	sidecar.observe("test", unfilled, strat.OdChgExitFill)
	path := filepath.Join(dir, BacktestLifecycleFile)
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("sidecar visible before publish: %v", err)
	}
	if err := sidecar.finish(true); err != nil {
		t.Fatal(err)
	}
	file, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	scanner := bufio.NewScanner(file)
	want := []string{
		`{"order_id":"1","kind":"entry_created","time_ms":10}`,
		`{"order_id":"1","kind":"entry_filled","time_ms":20}`,
		`{"order_id":"2","kind":"exit_created","time_ms":30}`,
		`{"order_id":"2","kind":"exit_filled","time_ms":40}`,
		`{"order_id":"3","kind":"closed_unfilled","time_ms":null}`,
	}
	for _, line := range want {
		if !scanner.Scan() || scanner.Text() != line {
			t.Fatalf("got %q, want %q (%v)", scanner.Text(), line, scanner.Err())
		}
	}
	if scanner.Scan() || scanner.Err() != nil {
		t.Fatalf("unexpected final scan %q (%v)", scanner.Text(), scanner.Err())
	}
}

func TestBacktestLifecycleDiscardsUnfinishedReport(t *testing.T) {
	dir := t.TempDir()
	sidecar, err := newBacktestLifecycle(dir)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := sidecar.buffer.WriteString("{}\n"); err != nil {
		t.Fatal(err)
	}
	if err := sidecar.finish(false); err != nil {
		t.Fatal(err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 0 {
		t.Fatalf("unfinished report left files %v (%v)", files, err)
	}
}

func TestBacktestLifecycleLeavesFilesAloneWhenDisabled(t *testing.T) {
	t.Setenv(backtestLifecycleEnv, "")
	dir := t.TempDir()
	path := filepath.Join(dir, BacktestLifecycleFile)
	if err := os.WriteFile(path, []byte("old run"), 0600); err != nil {
		t.Fatal(err)
	}
	backtest := &BackTest{BackTestLite: &BackTestLite{BTResult: NewBTResult()}}
	backtest.OutDir = dir
	if sidecar := backtest.startOrderLifecycle(); sidecar != nil {
		t.Fatal("disabled lifecycle attached a recorder")
	}
	if data, err := os.ReadFile(path); err != nil || string(data) != "old run" {
		t.Fatalf("disabled lifecycle touched existing sidecar: %q (%v)", data, err)
	}
}

func TestBacktestLifecyclePublishFailureKeepsCoreReport(t *testing.T) {
	dir := t.TempDir()
	sidecar, err := newBacktestLifecycle(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = sidecar.finish(false) })
	detail := filepath.Join(dir, "detail.json")
	if err := os.WriteFile(detail, []byte("{}"), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, BacktestLifecycleFile), 0700); err != nil {
		t.Fatal(err)
	}
	if err := sidecar.finish(true); err == nil {
		t.Fatal("expected atomic publish to fail")
	}
	if raw, err := os.ReadFile(detail); err != nil || string(raw) != "{}" {
		t.Fatalf("core report = %q (%v)", raw, err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 2 {
		t.Fatalf("publish failure left files %v (%v)", files, err)
	}
}
