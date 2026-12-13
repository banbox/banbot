package task

import (
	"context"
	"github.com/banbox/banbot/orm/sqlitex"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
)

func TestBacktestArgsUseDoubleDash(t *testing.T) {
	got := BacktestArgs("$backtest/t/run", "$backtest/t/config.yml", true)
	want := "--separate --out $backtest/t/run --prg uiPrg --no-default --config $backtest/t/config.yml"
	if got != want {
		t.Fatalf("args = %q, want %q", got, want)
	}
	if !ArgsSeparate(got) || ArgsSeparate(BacktestArgs("a", "b", false)) {
		t.Fatal("separate flag not detected")
	}
}

func TestRerunArgs(t *testing.T) {
	fallback := BacktestArgs("$backtest/new/run", "$backtest/new/config.yml", false)
	got, err := RerunArgs(BacktestArgs("$backtest/old/run", "$backtest/old/config.yml", true), "$backtest/new", fallback)
	if err != nil || got != "--separate --out $backtest/new/run --prg uiPrg --no-default --config $backtest/new/config.yml" {
		t.Fatalf("rerun = %q, %v", got, err)
	}
	if got, err := RerunArgs("", "x", "fallback"); err != nil || got != "fallback" {
		t.Fatalf("empty original = %q, %v", got, err)
	}
	for _, bad := range []string{"--out /abs --config $backtest/a/config.yml", "--out $backtest/a", "--out $backtest/a --out $backtest/b --config $backtest/c"} {
		if _, err := RerunArgs(bad, "$backtest/n", fallback); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}

func TestNormalizeArgsIsIdempotent(t *testing.T) {
	legacy := "-separate -out $backtest/a -prg uiPrg -no-default -config $backtest/a/config.yml"
	want := "--separate --out $backtest/a --prg uiPrg --no-default --config $backtest/a/config.yml"
	if got := NormalizeArgs(legacy); got != want {
		t.Fatalf("normalize = %q", got)
	}
	if got := NormalizeArgs(want); got != want {
		t.Fatalf("second pass changed args: %q", got)
	}
	if got := NormalizeArgs("-config=x.yml -1 -x"); got != "--config=x.yml -1 -x" {
		t.Fatalf("got %q", got)
	}
}

func TestMigrateLegacyArgsRewritesStoredRows(t *testing.T) {
	qu, conn, err := ormu.ConnAt(context.Background(), testReg(t), filepath.Join(t.TempDir(), "banpub.db"))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx := context.Background()
	legacy := "-separate -out $backtest/a -prg uiPrg -no-default -config $backtest/a/config.yml"
	modern := BacktestArgs("$backtest/b", "$backtest/b/config.yml", false)
	optimize := `{"args":["optimize","-config","x"]}`
	rows := []ormu.AddTaskParams{
		{Mode: "backtest", Path: "a", Args: legacy},
		{Mode: "backtest", Path: "b", Args: modern},
		{Mode: "backtest", Path: "c"},
		{Mode: "optimize", Path: "d", Args: optimize},
	}
	want := []string{NormalizeArgs(legacy), modern, "", optimize}
	var ids []int64
	for _, row := range rows {
		task, addErr := qu.AddTask(ctx, row)
		if addErr != nil {
			t.Fatal(addErr)
		}
		ids = append(ids, task.ID)
	}
	if want[0] == legacy {
		t.Fatal("fixture is not legacy")
	}
	n, mErr := MigrateLegacyArgs(ctx, conn.DB)
	if mErr != nil || n != 1 {
		t.Fatalf("migrated %d rows, %v", n, mErr)
	}
	for i, id := range ids {
		task, getErr := qu.GetTask(ctx, id)
		if getErr != nil || task.Args != want[i] {
			t.Fatalf("task %d args = %q, want %q (%v)", id, task.Args, want[i], getErr)
		}
	}
	if n, mErr = MigrateLegacyArgs(ctx, conn.DB); mErr != nil || n != 0 {
		t.Fatalf("second run migrated %d rows, %v", n, mErr)
	}
}

func testReg(t *testing.T) *sqlitex.Registry {
	t.Helper()
	reg := sqlitex.NewRegistry()
	t.Cleanup(func() { reg.Close() })
	return reg
}
