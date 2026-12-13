package ormo

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

type cancelOrderRows struct {
	DBTX
	table  string
	cancel context.CancelFunc
}

func (db cancelOrderRows) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	rows, err := db.DBTX.QueryContext(ctx, query, args...)
	if err == nil && strings.Contains(query, " from "+db.table+" ") {
		db.cancel()
	}
	return rows, err
}

func TestGetOrdersContextRejectsInterruptedRows(t *testing.T) {
	state := NewOrderState()
	state.BindTradesPath(filepath.Join(t.TempDir(), "orders.db"))
	if err := InitLiveTasksWithState(context.Background(), state, []string{"default"}, "runtime", false); err != nil {
		t.Fatal(err)
	}
	taskID := state.GetTaskID("default")
	if _, err := state.ArchiveOrder(context.Background(), archiveView(taskID, 1, 1), "test"); err != nil {
		t.Fatal(err)
	}
	_, conn, err := state.ReadConn(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	for _, table := range []string{"iorder", "exorder"} {
		t.Run(table, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			sess := New(cancelOrderRows{DBTX: conn, table: table, cancel: cancel})
			rows, err := sess.GetOrdersContext(ctx, GetOrdersArgs{TaskID: taskID, Status: 2})
			if rows != nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("expected canceled read without partial rows, got %v, %v", rows, err)
			}
		})
	}
}
