package runtime

import (
	"context"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	ords "github.com/banbox/banbot/biz/orders"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
)

// stripArchiveKeys leaves the archived rows without a key.
func stripArchiveKeys(t *testing.T, f *hubTSFixture) {
	t.Helper()
	_, conn, err := f.rt.Orders.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(context.Background(), "update iorder set info=''"); err != nil {
		t.Fatal(err)
	}
}

// seedFixture has a shared history task holding one archived order per key, oldest first.
func seedFixture(t *testing.T, keys []string) *hubTSFixture {
	t.Helper()
	f, _ := hubPerfFixture(t, false)
	enablePerf(t, f.rt, perfTestConfig(true))
	f.rt.Orders.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	ords.EnsureTimeSeriesOrderTask(f.rt.BizDeps())
	task := f.rt.Orders.GetTaskID("default")
	for i, key := range keys {
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{TaskID: task, Symbol: "BTC", Sid: 1, Timeframe: "ws", Strategy: "legacy",
			Status: ormo.InOutStatusFullExit, Profit: -50, ProfitRate: -0.5, EnterAt: int64(10 + i), ExitAt: int64(20 + i)},
			Enter: &ormo.ExOrder{Enter: true, Symbol: "BTC", Side: "buy", Filled: 1, Average: 100}}
		if _, err := f.rt.Orders.ArchiveOrder(context.Background(), od, key); err != nil {
			t.Fatal(err)
		}
	}
	return f
}

// otherAccountKey is the archive key of a lot of another account of the bot.
func otherAccountKey(account, lot string) string {
	return "fx:dry_run|" + account + "|USDT|legacy|" + lot
}

func TestPerfSeedSkipsOtherDryRunAccounts(t *testing.T) {
	f := seedFixture(t, []string{otherAccountKey("user2", "b1"), otherAccountKey("user2", "b2")})
	hubPerfClose(t, f, "a", 110)
	tr := lookupPerfTracker(f.rt)
	if tr == nil || !tr.flush(5*time.Second) {
		t.Fatal("perf tracker missing or not drained")
	}
	got := f.rt.Core.JobPerf(core.KeyStratSidTf("legacy", 1, "ws"))
	if got == nil || got.Num != 1 || got.TotProfit <= 0 {
		t.Fatalf("score includes another account's orders: %+v", got)
	}
}

// Two accounts of one dry-run task, each seeded from its own rows only.
func TestPerfSeedPerDryRunAccount(t *testing.T) {
	f := seedFixture(t, nil)
	first := f.rt.BizDeps()
	owner, ok := first.OwnerAccount()
	if !ok || first.HubOrderBridge == nil {
		t.Fatal("no owner account")
	}
	second := *first
	bridge := *first.HubOrderBridge
	bridge.Account.Account = "user2"
	second.HubOrderBridge = &bridge
	task := f.rt.Orders.GetTaskID("default")
	for i, key := range []string{otherAccountKey(owner.Account, "a1"), otherAccountKey("user2", "b1"),
		otherAccountKey(owner.Account, "a2"), otherAccountKey("user2", "b2")} {
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{TaskID: task, Symbol: "BTC", Sid: 1, Timeframe: "ws", Strategy: "legacy",
			Status: ormo.InOutStatusFullExit, Profit: 10, EnterAt: int64(100 + i), ExitAt: int64(200 + i)},
			Enter: &ormo.ExOrder{Enter: true, Symbol: "BTC", Side: "buy", Filled: 1, Average: 100}}
		if _, err := f.rt.Orders.ArchiveOrder(context.Background(), od, key); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		deps *biz.RuntimeDeps
		want []string
	}{{first, []string{"a1", "a2"}}, {&second, []string{"b1", "b2"}}} {
		job := &perfJobHist{}
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: "BTC", Sid: 1, Timeframe: "ws", Strategy: "legacy"}}
		(&perfTracker{r: f.rt}).seed(c.deps, job, od, 10)
		var got []string
		for _, e := range job.ring {
			got = append(got, e.key)
		}
		if !slices.Equal(got, c.want) {
			t.Fatalf("seeded %v, want %v", got, c.want)
		}
	}
}

// The seeded lots of the account itself, of rows without a key and of a real run.
func TestPerfSeedKeeps(t *testing.T) {
	own := func(f *hubTSFixture, lot string) string {
		key, ok := f.rt.BizDeps().OwnerAccount()
		if !ok {
			t.Fatal("no owner account")
		}
		return key.VenueSessionIdentity + "|" + key.Account + "|" + key.SettlementDomain + "|legacy|" + lot
	}
	seededN := func(f *hubTSFixture, real bool, limit int) []string {
		deps := *f.rt.BizDeps()
		if real {
			state, err := core.NewState(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			state.SetMode(core.ModeLive)
			state.SetEnv(core.EnvProd)
			if !state.IsReal() {
				t.Fatal("not a real run")
			}
			deps.Core = state
		}
		job := &perfJobHist{}
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: "BTC", Sid: 1, Timeframe: "ws", Strategy: "legacy"}}
		(&perfTracker{r: f.rt}).seed(&deps, job, od, limit)
		var keys []string
		for _, e := range job.ring {
			keys = append(keys, e.key)
		}
		return keys
	}
	seeded := func(f *hubTSFixture, real bool) []string { return seededN(f, real, 10) }

	// one account: its own rows, and a row without an archive key
	f := seedFixture(t, []string{"keyless"})
	stripArchiveKeys(t, f)
	task := f.rt.Orders.GetTaskID("default")
	for i, lot := range []string{"a1", "a2"} {
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{TaskID: task, Symbol: "BTC", Sid: 1, Timeframe: "ws", Strategy: "legacy",
			Status: ormo.InOutStatusFullExit, Profit: 10, EnterAt: int64(100 + i), ExitAt: int64(200 + i)},
			Enter: &ormo.ExOrder{Enter: true, Symbol: "BTC", Side: "buy", Filled: 1, Average: 100}}
		if _, err := f.rt.Orders.ArchiveOrder(context.Background(), od, own(f, lot)); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := seeded(f, false), []string{"db:1", "a1", "a2"}; !slices.Equal(got, want) {
		t.Fatalf("seeded %v, want %v", got, want)
	}

	// the other account's newer rows do not take the account's place in the history window
	f = seedFixture(t, nil)
	task = f.rt.Orders.GetTaskID("default")
	for i, key := range []string{own(f, "a1"), own(f, "a2"), otherAccountKey("user2", "b1"), otherAccountKey("user2", "b2")} {
		od := &ormo.InOutOrder{IOrder: &ormo.IOrder{TaskID: task, Symbol: "BTC", Sid: 1, Timeframe: "ws", Strategy: "legacy",
			Status: ormo.InOutStatusFullExit, Profit: 10, EnterAt: int64(100 + i), ExitAt: int64(200 + i)},
			Enter: &ormo.ExOrder{Enter: true, Symbol: "BTC", Side: "buy", Filled: 1, Average: 100}}
		if _, err := f.rt.Orders.ArchiveOrder(context.Background(), od, key); err != nil {
			t.Fatal(err)
		}
	}
	if got, want := seededN(f, false, 2), []string{"a1", "a2"}; !slices.Equal(got, want) {
		t.Fatalf("seeded %v, want %v", got, want)
	}

	// a real run's task belongs to one account: nothing is filtered
	f = seedFixture(t, []string{otherAccountKey("user2", "b1")})
	if got, want := seeded(f, true), []string{"b1"}; !slices.Equal(got, want) {
		t.Fatalf("real run seeded %v, want %v", got, want)
	}
}

// Deliberate: a dry-run task is named after the bot, so after an account is renamed (or removed) the rows recorded
// under its old name belong to another account and no longer seed the tracker, even with one account configured.
func TestPerfSeedDropsRenamedDryRunAccount(t *testing.T) {
	f := seedFixture(t, []string{otherAccountKey("oldname", "a1"), otherAccountKey("oldname", "a2")})
	job := &perfJobHist{}
	od := &ormo.InOutOrder{IOrder: &ormo.IOrder{Symbol: "BTC", Sid: 1, Timeframe: "ws", Strategy: "legacy"}}
	(&perfTracker{r: f.rt}).seed(f.rt.BizDeps(), job, od, 10)
	if len(job.ring) != 0 {
		t.Fatalf("seeded %d rows of the old account name", len(job.ring))
	}
}
