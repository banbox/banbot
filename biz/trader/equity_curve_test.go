package trader

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banexg/errs"
)

func equityRecorderFixture(t *testing.T) (*EquityRecorder, *ormo.OrderState, int64, *EquityInputs, *int64) {
	t.Helper()
	state := ormo.NewOrderState()
	state.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	if err := ormo.InitLiveTasksWithState(context.Background(), state, []string{"acc"}, "bot", true); err != nil {
		t.Fatal(err)
	}
	task := state.GetTaskID("acc")
	deps := &biz.RuntimeDeps{
		Env:    &rtenv.Env{},
		Orders: state, Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}})}
	now := new(int64)
	rec := NewEquityRecorder(deps, func() int64 { return *now })
	in := &EquityInputs{Account: "acc", TaskID: task, Currency: "USDT", Real: true}
	rec.collect = func(context.Context, string, bool) (EquityInputs, *errs.Error) { return *in, nil }
	return rec, state, task, in, now
}

func readEquityRows(t *testing.T, state *ormo.OrderState, task int64) []*ormo.EquitySnapshot {
	t.Helper()
	_, conn, err := state.ReadConn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	rows, err := ormo.ListEquitySnapshots(context.Background(), conn, task, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

func TestEquityRecorderAnchorsBaseAndIgnoresDeposits(t *testing.T) {
	rec, state, task, in, now := equityRecorderFixture(t)
	// First record: account holds 10050 of which the bot made 50 -> base 10000.
	in.Equity, in.EquityValid, in.BotPnL, in.OpenOrders = 10050, true, 50, 2
	*now = 1000
	rec.RecordAll(true)
	// A 5000 deposit and an unrelated trade move the account, not the bot.
	in.Equity, in.BotPnL = 15200, 70
	*now = 2000
	rec.RecordAll(true)
	rows := readEquityRows(t, state, task)
	if len(rows) != 2 {
		t.Fatalf("rows=%d", len(rows))
	}
	if rows[0].BotEquity != 10050 || rows[1].BotEquity != 10070 || rows[1].BotPnL != 70 {
		t.Fatalf("bot curve follows the account instead of the bot: %+v %+v", rows[0], rows[1])
	}
	if rows[1].AccountEquity == nil || *rows[1].AccountEquity != 15200 || rows[0].OpenOrders != 2 {
		t.Fatalf("account series wrong: %+v", rows[1])
	}
}

func TestEquityRecorderWaitsForAnchorAndSkipsExchangeInDryRun(t *testing.T) {
	rec, state, task, in, now := equityRecorderFixture(t)
	in.EquityValid, in.BotPnL = false, 5
	*now = 1000
	rec.RecordAll(true)
	if rows := readEquityRows(t, state, task); len(rows) != 0 {
		t.Fatalf("recorded without anchor: %+v", rows)
	}
	// dry_run: simulated equity anchors the bot curve but is no exchange equity.
	in.Real, in.Equity, in.EquityValid = false, 1000, true
	*now = 2000
	rec.RecordAll(true)
	rows := readEquityRows(t, state, task)
	if len(rows) != 1 || rows[0].AccountEquity != nil || rows[0].BotEquity != 1000 {
		t.Fatalf("dry_run row: %+v", rows)
	}
	// Exchange read failure later: bot series continues, account equity empty.
	in.Real, in.EquityValid, in.BotPnL = true, false, 9
	*now = 3000
	rec.RecordAll(true)
	rows = readEquityRows(t, state, task)
	if len(rows) != 2 || rows[1].AccountEquity != nil || rows[1].BotEquity != 1004 {
		t.Fatalf("failed sync row: %+v", rows[1])
	}
}

func TestEquityRecorderSkipsUnrecordedTasksAndPrunesHourly(t *testing.T) {
	rec, state, task, in, now := equityRecorderFixture(t)
	in.TaskID = -1
	rec.RecordAll(true)
	in.TaskID, in.Equity, in.EquityValid = task, 100, true
	// An old full-resolution burst gets thinned by the next record.
	*now = ormo.EquityFullResMS + 3*3600*1000
	_, conn, _ := state.Conn(context.Background(), true)
	_ = ormo.EnsureEquitySnapshotTable(context.Background(), conn)
	for ts := int64(1); ts <= 12; ts++ {
		_ = ormo.InsertEquitySnapshot(context.Background(), conn, &ormo.EquitySnapshot{TaskID: task, TsMS: ts * 60000})
	}
	conn.Close()
	rec.RecordAll(true)
	rows := readEquityRows(t, state, task)
	if len(rows) != 2 {
		t.Fatalf("want 1 hourly + 1 new, got %d", len(rows))
	}
}

// A recorder built without an explicit clock stamps snapshots with the runtime's simulated time, never the wall
// clock; without any clock it refuses to build.
func TestEquityRecorderStampsSimulatedRuntimeTime(t *testing.T) {
	rec, state, task, in, _ := equityRecorderFixture(t)
	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(1_500_000_000_000)
	rec = NewEquityRecorder(&biz.RuntimeDeps{Env: &rtenv.Env{Clock: clock}, Orders: rec.deps.Orders, Accounts: rec.deps.Accounts}, nil)
	rec.collect = func(context.Context, string, bool) (EquityInputs, *errs.Error) { return *in, nil }
	in.Equity, in.EquityValid, in.BotPnL = 1000, true, 5
	rec.RecordAll(true)
	rows := readEquityRows(t, state, task)
	if len(rows) != 1 || rows[0].TsMS != 1_500_000_000_000 {
		t.Fatalf("snapshot not stamped with the simulated clock: %+v", rows)
	}
	defer func() {
		if recover() == nil {
			t.Fatal("a recorder without any clock must not fall back to the wall clock")
		}
	}()
	NewEquityRecorder(&biz.RuntimeDeps{Env: &rtenv.Env{}}, nil)
}

// The recorder stores the open-profit split of the reading with its snapshot.
func TestEquityRecorderStoresOpenSplit(t *testing.T) {
	rec, state, task, in, now := equityRecorderFixture(t)
	in.Equity, in.EquityValid, in.BotPnL, in.OpenOrders = 1000, true, 3, 2
	in.OpenAttr = &ormo.OpenAttr{Strategies: map[string]float64{"a": 3}, Markets: map[string]float64{"m": 3}}
	*now = 1000
	rec.RecordAll(true)
	rows := readEquityRows(t, state, task)
	if len(rows) != 1 || rows[0].OpenAttr == nil || rows[0].OpenAttr.Strategies["a"] != 3 || rows[0].OpenAttr.Markets["m"] != 3 {
		t.Fatalf("split not stored: %+v", rows)
	}
}

// On a task that dry-run accounts once shared, the curve goes on from the account's own equity, not from the latest
// mixed row.
func TestEquityRecorderReanchorsSharedTask(t *testing.T) {
	rec, state, task, in, now := equityRecorderFixture(t)
	in.Equity, in.EquityValid, in.BotPnL = 500, true, 0
	*now = 1000
	rec.RecordAll(true) // another account's row, anchored at 500
	state.SetTask("acc", &ormo.BotTask{ID: task, Info: `{"account":"acc","shared_since":1500}`})
	in.Equity, in.BotPnL = 10070, 70
	*now = 2000
	rec.RecordAll(true)
	in.Equity, in.BotPnL = 10090, 90
	*now = 3000
	rec.RecordAll(true)
	rows := readEquityRows(t, state, task)
	if len(rows) != 3 || rows[1].BotEquity != 10070 || rows[2].BotEquity != 10090 {
		t.Fatalf("base of another account kept: %+v", rows)
	}
}

// Another process may mark a paper task shared after this one read it: the next reading takes that over.
func TestCollectEquityInputsRereadsSharedMark(t *testing.T) {
	rec, state, task, _, _ := equityRecorderFixture(t)
	_, conn, err := state.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	if _, e := conn.ExecContext(context.Background(), `update bottask set info='{"account":"acc","shared_since":5}' where id=$1`, task); e != nil {
		t.Fatal(e)
	}
	conn.Close()
	if _, err := CollectEquityInputs(context.Background(), rec.deps, "acc", false); err != nil {
		t.Fatal(err)
	}
	if got := state.GetTask("acc").Owner().SharedSince; got != 5 {
		t.Fatalf("shared_since = %d", got)
	}
}
