package orders

import (
	"context"
	"path/filepath"
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// The run prepares the tasks in the database the robots open: each account then finds its own.
func TestPrepareTimeSeriesOrderTasks(t *testing.T) {
	ctx, dir := context.Background(), t.TempDir()
	if err := PrepareTimeSeriesOrderTasks(ctx, dir, "bot", []string{"user2", "user1"}, false); err != nil {
		t.Fatal(err)
	}
	for account, want := range map[string]string{"user1": "bot", "user2": "dry_run:bot/user2"} {
		state := ormo.NewOrderState()
		state.BindTradesPath(filepath.Join(dir, "orders_bot.db"))
		if err := ormo.InitLiveTasksWithState(ctx, state, []string{account}, "bot", false); err != nil {
			t.Fatal(err)
		}
		if task := state.GetTask(account); task.Name != want {
			t.Errorf("%s: task %q, want %q", account, task.Name, want)
		}
		_ = state.SQLite().Close()
	}
}
