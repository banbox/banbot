package ormo

import (
	"context"
	"path/filepath"
	"testing"
)

func TestOrderStateStorageIsolation(t *testing.T) {
	first, second := NewOrderState(), NewOrderState()
	for index, state := range []*OrderState{first, second} {
		state.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
		if err := InitLiveTasksWithState(context.Background(), state, []string{"default"}, "runtime", false); err != nil {
			t.Fatal(err)
		}
		task := state.GetTask("default")
		if task == nil || task.ID <= 0 {
			t.Fatal("live task was not persisted")
		}
		snap := &EquitySnapshot{TaskID: task.ID, TsMS: 1000, BotEquity: float64(index + 1)}
		if err := SaveEquitySnapshot(context.Background(), state, snap); err != nil {
			t.Fatal(err)
		}
	}
	for index, state := range []*OrderState{first, second} {
		_, conn, err := state.Conn(context.Background(), false)
		if err != nil {
			t.Fatal(err)
		}
		rows, err := ListEquitySnapshots(context.Background(), conn, state.GetTaskID("default"), 0, 2000)
		conn.Close()
		if err != nil || len(rows) != 1 || rows[0].BotEquity != float64(index+1) {
			t.Fatalf("runtime %d snapshot: %v, %v", index, rows, err)
		}
	}
	if _, _, err := NewOrderState().Conn(context.Background(), true); err == nil {
		t.Fatal("unbound order state used the legacy database")
	}
}
