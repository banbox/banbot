package ormo

import (
	"context"
	"path/filepath"
	"testing"
)

type identityDB struct {
	t    *testing.T
	path string
}

func newIdentityDB(t *testing.T) *identityDB {
	return &identityDB{t: t, path: filepath.Join(t.TempDir(), "orders.db")}
}

// start is one run of the bot "bot": the task of each of its accounts.
func (d *identityDB) start(real bool, accounts ...string) map[string]*BotTask {
	d.t.Helper()
	state := NewOrderState()
	d.t.Cleanup(func() { _ = state.SQLite().Close() })
	state.BindTradesPath(d.path)
	if err := InitLiveTasksWithState(context.Background(), state, accounts, "bot", real); err != nil {
		d.t.Fatal(err)
	}
	res := map[string]*BotTask{}
	for _, account := range accounts {
		res[account] = state.GetTask(account)
	}
	return res
}

func (d *identityDB) exec(query string, args ...any) {
	d.t.Helper()
	state := NewOrderState()
	defer func() { _ = state.SQLite().Close() }()
	state.BindTradesPath(d.path)
	_, conn, err := state.Conn(context.Background(), true)
	if err != nil {
		d.t.Fatal(err)
	}
	defer conn.Close()
	if _, e := conn.ExecContext(context.Background(), query, args...); e != nil {
		d.t.Fatal(e)
	}
}

// legacy writes the task an earlier version shared, with one closed order per named account ("" = no archive key).
func (d *identityDB) legacy(accounts ...string) {
	d.t.Helper()
	d.exec(`insert into bottask(id,mode,name,create_at,start_at,stop_at,info) values(1,'live','bot',1,1,0,'')`)
	for i, account := range accounts {
		info := "{}"
		if account != "" {
			info = `{"archive_key":"venue|` + account + `|USDT|s|` + string(rune('a'+i)) + `"}`
		}
		d.exec(`insert into iorder(task_id,symbol,sid,timeframe,short,status,enter_tag,stop,init_price,quote_cost,exit_tag,
			leverage,enter_at,exit_at,strategy,stg_ver,max_pft_rate,max_draw_down,profit_rate,profit,info)
			values(1,'A/USDT',1,'1m',0,?,'',0,1,1,'',1,1,2,'s',1,0,0,0,?,?)`, InOutStatusFullExit, 10*(i+1), info)
	}
}

func TestDryRunTaskIdentity(t *testing.T) {
	check := func(t *testing.T, got map[string]*BotTask, account, name string, shared bool) {
		t.Helper()
		task := got[account]
		if task == nil || task.Name != name || task.Owner().SharedSince > 0 != shared {
			t.Fatalf("%s: task %+v, want name %q shared %v", account, task, name, shared)
		}
	}
	t.Run("single account keeps the bot task", func(t *testing.T) {
		d := newIdentityDB(t)
		d.legacy("user1", "user1")
		got := d.start(false, "user1")
		check(t, got, "user1", "bot", false)
		if got["user1"].ID != 1 {
			t.Fatalf("task id changed: %d", got["user1"].ID)
		}
		// a second account added later gets its own, whatever the name order
		got = d.start(false, "a_new", "user1")
		check(t, got, "user1", "bot", false)
		check(t, got, "a_new", "dry_run:bot/a_new", false)
	})
	t.Run("a shared history stays with the first account that has orders in it", func(t *testing.T) {
		d := newIdentityDB(t)
		d.legacy("user3", "user2")
		got := d.start(false, "user3", "user1", "user2")
		check(t, got, "user2", "bot", true)
		check(t, got, "user1", "dry_run:bot/user1", false)
		check(t, got, "user3", "dry_run:bot/user3", false)
		again := d.start(false, "user1", "user2", "user3")
		for account, task := range got {
			if again[account].ID != task.ID {
				t.Fatalf("%s moved from task %d to %d", account, task.ID, again[account].ID)
			}
		}
		// each account alone, as a process of its own or after the others were removed
		for account, task := range got {
			if alone := d.start(false, account); alone[account].ID != task.ID {
				t.Fatalf("%s alone got task %d, has %d", account, alone[account].ID, task.ID)
			}
		}
		// the owner's name is not taken over by a later account
		check(t, d.start(false, "other"), "other", "dry_run:bot/other", false)
	})
	t.Run("rows without an account go to the first account and count as shared", func(t *testing.T) {
		d := newIdentityDB(t)
		d.legacy("")
		got := d.start(false, "user2", "user1")
		check(t, got, "user1", "bot", true)
		check(t, got, "user2", "dry_run:bot/user2", false)
	})
	t.Run("new bot", func(t *testing.T) {
		d := newIdentityDB(t)
		got := d.start(false, "user2", "user1")
		check(t, got, "user1", "bot", false)
		check(t, got, "user2", "dry_run:bot/user2", false)
	})
	t.Run("real runs keep their names and never see paper history", func(t *testing.T) {
		d := newIdentityDB(t)
		paper := d.start(false, "user1", "user2")
		live := d.start(true, "user1", "user2")
		for _, account := range []string{"user1", "user2"} {
			check(t, live, account, "bot/"+account, false)
			if live[account].Info != "" || live[account].ID == paper[account].ID {
				t.Fatalf("real task of %s: %+v", account, live[account])
			}
		}
	})
}

func TestClosedProfitSumOfSharedTask(t *testing.T) {
	d := newIdentityDB(t)
	d.legacy("user1", "user2", "")
	state := NewOrderState()
	defer func() { _ = state.SQLite().Close() }()
	state.BindTradesPath(d.path)
	_, conn, err := state.Conn(context.Background(), true)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for account, want := range map[string]float64{"": 60, "user1": 40, "user2": 50} {
		got, err := ClosedProfitSumOf(context.Background(), conn, 1, account)
		if err != nil || got != want {
			t.Fatalf("%q: %v %v, want %v", account, got, err, want)
		}
	}
}

// history reads the closed orders and their profit of the task an account runs on.
func (d *identityDB) history(task *BotTask, account string) (int, float64) {
	d.t.Helper()
	state := NewOrderState()
	defer func() { _ = state.SQLite().Close() }()
	state.BindTradesPath(d.path)
	_, conn, err := state.Conn(context.Background(), true)
	if err != nil {
		d.t.Fatal(err)
	}
	defer conn.Close()
	of := ""
	if task.Owner().SharedSince > 0 {
		of = account
	}
	orders, err := New(conn).GetOrders(context.Background(), GetOrdersArgs{TaskID: task.ID, Status: 2, Account: of})
	if err != nil {
		d.t.Fatal(err)
	}
	sum, err := ClosedProfitSumOf(context.Background(), conn, task.ID, of)
	if err != nil {
		d.t.Fatal(err)
	}
	pairs, _, err := New(conn).AccountTaskPairs(context.Background(), GetTaskPairsParams{TaskID: task.ID, EnterAt_2: 1 << 60}, of)
	if err != nil || (len(pairs) > 0) != (len(orders) > 0) {
		d.t.Fatal(pairs, len(orders), err)
	}
	return len(orders), sum
}

// legs gives the orders of legacy their entry legs, which reads require.
func (d *identityDB) legs() {
	d.exec(`insert into exorder(task_id,inout_id,symbol,enter,order_type,order_id,side,create_at,price,average,amount,filled,status,fee,fee_quote,fee_type,update_at)
		select task_id,id,symbol,1,'','','buy',1,1,1,1,1,4,0,0,'',1 from iorder`)
}

// Accounts run as processes of their own, in either order: each ends up with its own orders only.
func TestDryRunSeparateProcesses(t *testing.T) {
	for _, order := range [][]string{{"user1", "user2"}, {"user2", "user1"}} {
		d := newIdentityDB(t)
		d.legacy("user1", "user2") // profits 10 and 20
		d.legs()
		d.start(false, order[0])
		d.start(false, order[1])
		for account, want := range map[string]float64{"user1": 10, "user2": 20} {
			task := d.start(false, account)[account]
			if n, sum := d.history(task, account); n != 1 || sum != want {
				t.Errorf("%v %s: %d orders, profit %v, task %+v", order, account, n, sum, task)
			}
		}
	}
}

// The first process to start has no orders of its own: it keeps the task unfiltered only until the account that
// owns the orders starts, so that an account renamed before the upgrade still sees its history.
func TestDryRunFirstProcessWithoutOwnOrders(t *testing.T) {
	d := newIdentityDB(t)
	d.legacy("user1")
	d.legs()
	first := d.start(false, "user2")["user2"]
	if n, _ := d.history(first, "user2"); first.Name != "bot" || n != 1 {
		t.Fatalf("a renamed account keeps the history: %+v %d", first, n)
	}
	second := d.start(false, "user1")["user1"]
	if n, sum := d.history(second, "user1"); n != 1 || sum != 10 {
		t.Fatalf("user1 reads its earlier orders: %+v %d %v", second, n, sum)
	}
	first = d.start(false, "user2")["user2"]
	if n, sum := d.history(first, "user2"); first.Owner().SharedSince == 0 || n != 0 || sum != 0 {
		t.Fatalf("user2 must not keep user1's orders: %+v %d %v", first, n, sum)
	}
}

// An account that does not get the bot's task still reads the orders it had there, and only those.
func TestDryRunOtherAccountsKeepTheirOrders(t *testing.T) {
	d := newIdentityDB(t)
	d.legacy("user1", "user2", "user2", "")
	d.legs()
	got := d.start(false, "user1", "user2", "user3")
	for account, want := range map[string]struct {
		n   int
		sum float64
	}{"user1": {2, 50}, "user2": {2, 50}, "user3": {0, 0}} { // rows without a key stay with the owner
		if n, sum := d.history(got[account], account); n != want.n || sum != want.sum {
			t.Errorf("%s: %d orders, profit %v, want %+v (%+v)", account, n, sum, want, got[account])
		}
	}
	if got["user3"].Owner().EarlierTask != 0 || got["user2"].Owner().EarlierTask != got["user1"].ID {
		t.Errorf("earlier task: %+v %+v", got["user2"], got["user3"])
	}
}
