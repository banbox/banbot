package setup

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormu"
	"github.com/banbox/banbot/orm/sqlitex"
)

// A newest run that processed no candle is skipped: it is neither "Backtest ready" nor the run to deploy from.
func TestOnboardingBacktestSkipsRunsWithoutData(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "banpub.db")
	reg := sqlitex.NewRegistry()
	t.Cleanup(func() { _ = reg.Close() })
	qu, conn, openErr := ormu.ConnAt(ctx, reg, path)
	if openErr != nil {
		t.Fatal(openErr)
	}
	defer conn.Close()
	add := func(info string) int64 {
		id, err := qu.AddTask(ctx, ormu.AddTaskParams{Mode: "backtest", Status: ormu.BtStatusDone, Info: info})
		if err != nil {
			t.Fatal(err)
		}
		return id.ID
	}
	svc := New(Deps{PubDBPath: func() string { return path }, SQLite: func() *sqlitex.Registry { return reg }})
	add(`{"barNum":0}`)
	if state, id := svc.inspectOnboardingBacktest(ctx); state != OnboardingMissing || id != 0 {
		t.Fatalf("only a run without data: %v %d", state, id)
	}
	good := add(`{"barNum":10}`)
	add(`{"barNum":0}`)
	if state, id := svc.inspectOnboardingBacktest(ctx); state != OnboardingReady || id != good {
		t.Fatalf("state=%v id=%d want %d", state, id, good)
	}
}
