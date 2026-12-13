package ormo

import (
	"context"
	"path/filepath"
	"testing"
)

func newEquityState(t *testing.T) *OrderState {
	t.Helper()
	state := NewOrderState()
	state.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	if err := InitLiveTasksWithState(context.Background(), state, []string{"acc"}, "runtime", true); err != nil {
		t.Fatal(err)
	}
	return state
}

func TestEquitySnapshotSaveListAndReplace(t *testing.T) {
	state := newEquityState(t)
	task := state.GetTaskID("acc")
	acc := 10500.0
	for _, s := range []*EquitySnapshot{
		{TaskID: task, TsMS: 2000, BotPnL: 20, BotEquity: 10020, Currency: "USDT", OpenOrders: 1},
		{TaskID: task, TsMS: 1000, BotPnL: 10, BotEquity: 10010, AccountEquity: &acc, Currency: "USDT"},
		{TaskID: task, TsMS: 1000, BotPnL: 11, BotEquity: 10011, AccountEquity: &acc, Currency: "USDT"},
		{TaskID: task + 1, TsMS: 1500, BotPnL: 1, BotEquity: 1, Currency: "USDT"},
	} {
		if err := SaveEquitySnapshot(context.Background(), state, s); err != nil {
			t.Fatal(err)
		}
	}
	_, conn, err := state.ReadConn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rows, err := ListEquitySnapshots(context.Background(), conn, task, 0, 0)
	if err != nil || len(rows) != 2 {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	if rows[0].TsMS != 1000 || rows[0].BotPnL != 11 || rows[0].AccountEquity == nil || *rows[0].AccountEquity != acc {
		t.Fatalf("replace/order broken: %+v", rows[0])
	}
	if rows[1].AccountEquity != nil || rows[1].OpenOrders != 1 {
		t.Fatalf("null account equity lost: %+v", rows[1])
	}
	if rows, _ = ListEquitySnapshots(context.Background(), conn, task, 1500, 0); len(rows) != 1 {
		t.Fatalf("start filter: %v", rows)
	}
	base, cur, ok, err := LoadEquityBase(context.Background(), conn, task)
	if err != nil || !ok || base != 10000 || cur != "USDT" {
		t.Fatalf("base=%v cur=%v ok=%v err=%v", base, cur, ok, err)
	}
}

func TestEquitySnapshotMissingTableReadsEmptyAndEnsureIsIdempotent(t *testing.T) {
	state := newEquityState(t)
	task := state.GetTaskID("acc")
	ctx := context.Background()
	// An order database created before the table existed.
	_, conn, err := state.ReadConn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	rows, err := ListEquitySnapshots(ctx, conn, task, 0, 0)
	if err != nil || len(rows) != 0 {
		t.Fatalf("rows=%v err=%v", rows, err)
	}
	if _, _, ok, err := LoadEquityBase(ctx, conn, task); err != nil || ok {
		t.Fatalf("ok=%v err=%v", ok, err)
	}
	conn.Close()
	for i := 0; i < 3; i++ {
		if err := SaveEquitySnapshot(ctx, state, &EquitySnapshot{TaskID: task, TsMS: int64(i + 1)}); err != nil {
			t.Fatal(err)
		}
	}
	_, conn, _ = state.ReadConn(ctx)
	defer conn.Close()
	if rows, _ = ListEquitySnapshots(ctx, conn, task, 0, 0); len(rows) != 3 {
		t.Fatalf("rows=%d", len(rows))
	}
}

func TestPruneEquitySnapshotsDownsamplesAndExpires(t *testing.T) {
	state := newEquityState(t)
	task := state.GetTaskID("acc")
	ctx := context.Background()
	now := EquityMaxAgeMS + 10*equityHourMS
	step := int64(5 * 60 * 1000)
	_, conn, err := state.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if err := EnsureEquitySnapshotTable(ctx, conn); err != nil {
		t.Fatal(err)
	}
	insert := func(from, to int64) {
		for ts := from; ts < to; ts += step {
			if err := InsertEquitySnapshot(ctx, conn, &EquitySnapshot{TaskID: task, TsMS: ts}); err != nil {
				t.Fatal(err)
			}
		}
	}
	expired := int64(2 * equityHourMS)            // older than 2 years
	old := now - EquityFullResMS - 5*equityHourMS // hourly zone start (aligned to hour)
	old -= old % equityHourMS
	recent := now - EquityFullResMS + equityHourMS // inside full resolution
	insert(expired, expired+equityHourMS)
	insert(old, old+3*equityHourMS)
	insert(recent, recent+equityHourMS)
	if _, err := PruneEquitySnapshots(ctx, conn, task, now); err != nil {
		t.Fatal(err)
	}
	rows, _ := ListEquitySnapshots(ctx, conn, task, 0, 0)
	var nExpired, nOld, nRecent int
	for _, r := range rows {
		switch {
		case r.TsMS < expired+equityHourMS:
			nExpired++
		case r.TsMS < old+3*equityHourMS:
			nOld++
		default:
			nRecent++
		}
	}
	if nExpired != 0 || nOld != 3 || nRecent != int(equityHourMS/step) {
		t.Fatalf("expired=%d old=%d recent=%d", nExpired, nOld, nRecent)
	}
	if n, err := PruneEquitySnapshots(ctx, conn, task, now); err != nil || n != 0 {
		t.Fatalf("second prune not idempotent: n=%d err=%v", n, err)
	}
}

func TestClosedProfitSumCountsOnlyFinishedOrders(t *testing.T) {
	state := newEquityState(t)
	task := state.GetTaskID("acc")
	ctx := context.Background()
	_, conn, err := state.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ins := `insert into iorder (task_id, symbol, sid, timeframe, short, status, enter_tag, stop, init_price, quote_cost, exit_tag, leverage, enter_at, exit_at, strategy, stg_ver, max_pft_rate, max_draw_down, profit_rate, profit, info)
		values (?, 'A/USDT', 1, '1h', 0, ?, '', 0, 0, 0, '', 1, 0, 0, 's', 1, 0, 0, 0, ?, '{}')`
	for _, c := range []struct {
		task   int64
		status int
		profit float64
	}{{task, InOutStatusFullExit, 5}, {task, InOutStatusFullExit, -2}, {task, InOutStatusFullEnter, 100}, {task + 1, InOutStatusFullExit, 7}} {
		if _, err := conn.ExecContext(ctx, ins, c.task, c.status, c.profit); err != nil {
			t.Fatal(err)
		}
	}
	sum, err := ClosedProfitSum(ctx, conn, task)
	if err != nil || sum != 3 {
		t.Fatalf("sum=%v err=%v", sum, err)
	}
}
