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
