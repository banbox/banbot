package ormo

import (
	"context"
	"path/filepath"
	"sync"
	"testing"
)

// Accounts of one run start together, each with its own registry: every one of them must get its task, and a
// later start must find the same one.
func TestInitLiveTasksConcurrentStart(t *testing.T) {
	ctx := context.Background()
	for _, existing := range []bool{false, true} {
		for round := range 20 {
			path := filepath.Join(t.TempDir(), "orders.db")
			if existing {
				st := NewOrderState()
				st.BindTradesPath(path)
				_, conn, err := st.Conn(ctx, true)
				if err != nil {
					t.Fatal(err)
				}
				conn.Close()
				_ = st.SQLite().Close()
			}
			names := []string{"user1", "user2"}
			states := make([]*OrderState, len(names))
			var wg sync.WaitGroup
			gate := make(chan struct{})
			for i, name := range names {
				st := NewOrderState()
				st.BindTradesPath(path)
				states[i] = st
				wg.Add(1)
				go func() {
					defer wg.Done()
					<-gate
					if err := InitLiveTasksWithState(ctx, st, []string{name}, "bot", false); err != nil {
						t.Errorf("existing=%v round %d %s: %v", existing, round, name, err)
					}
				}()
			}
			close(gate)
			wg.Wait()
			first := []int64{states[0].GetTaskID("user1"), states[1].GetTaskID("user2")}
			if first[0] <= 0 || first[1] <= 0 || first[0] == first[1] {
				t.Errorf("existing=%v round %d: task ids %v", existing, round, first)
			}
			for i, name := range names {
				again := NewOrderState()
				again.BindTradesPath(path)
				if err := InitLiveTasksWithState(ctx, again, []string{name}, "bot", false); err != nil {
					t.Fatal(err)
				}
				if got := again.GetTaskID(name); got != first[i] {
					t.Errorf("existing=%v round %d: %s restarted on task %d, was %d", existing, round, name, got, first[i])
				}
				_ = again.SQLite().Close()
				_ = states[i].SQLite().Close()
			}
			if t.Failed() {
				return
			}
		}
	}
}
