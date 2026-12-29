package access

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/web/live/common"
)

// A removed dry-run account is offered at login only when it has closed orders of its own, in its task or in the one
// the accounts once shared.
func TestAccountToShowNeedsOwnPaperHistory(t *testing.T) {
	ctx := context.Background()
	orders := ormo.NewOrderState()
	t.Cleanup(func() { _ = orders.SQLite().Close() })
	orders.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	if err := ormo.InitLiveTasksWithState(ctx, orders, []string{"seed"}, "bot", false); err != nil {
		t.Fatal(err)
	}
	queries, conn, err := orders.Conn(ctx, true)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	add := func(account string, task int64) {
		t.Helper()
		id, err := queries.AddIOrder(ctx, ormo.AddIOrderParams{TaskID: task, Symbol: "A/USDT", Status: ormo.InOutStatusFullExit,
			Info: `{"archive_key":"v|` + account + `|USDT|s|1"}`})
		if err == nil {
			_, err = queries.AddExOrder(ctx, ormo.AddExOrderParams{TaskID: task, InoutID: id, Symbol: "A/USDT", Enter: true, Side: "buy"})
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	// "shared" was written to the bot's task before it had an owner
	add("shared", orders.GetTaskID("seed"))
	own := ormo.NewOrderState()
	t.Cleanup(func() { _ = own.SQLite().Close() })
	own.BindTradesPath(filepath.Join(t.TempDir(), "unused.db"))
	spec := config.NewSpec(&config.Config{Name: "bot", Accounts: map[string]*config.AccountConfig{}})
	state := core.NewStateWith()
	state.SetMode(core.ModeLive)
	state.SetEnv(core.EnvDryRun)
	h := New(&common.Core{Deps: &biz.RuntimeDeps{Env: &rtenv.Env{Config: spec, Core: state}, Orders: own}})
	show := func(account string) bool {
		t.Helper()
		got, err := h.accountToShow(ctx, queries, account)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	// the rows are "shared"'s own, whoever owns the task; its owner has none
	if !show("shared") || show("stranger") || show("seed") {
		t.Fatalf("owned task: shared=%v stranger=%v seed=%v", show("shared"), show("stranger"), show("seed"))
	}
	if _, err := conn.ExecContext(ctx, `update bottask set info='{"account":"seed","shared_since":1}'`); err != nil {
		t.Fatal(err)
	}
	if !show("shared") || show("stranger") {
		t.Fatalf("shared history: shared=%v stranger=%v", show("shared"), show("stranger"))
	}
}
