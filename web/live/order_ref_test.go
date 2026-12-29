package live

import (
	"testing"

	"github.com/banbox/banbot/orm/ormo"
)

// An order keeps one identity across its close: the database ID changes, order_ref does not.
func TestOrdersCarryStableRefOpenAndClosed(t *testing.T) {
	type rows struct {
		Items []struct {
			ID       int64  `json:"id"`
			OrderRef string `json:"order_ref"`
		} `json:"items"`
	}
	closed := newHistoryFixture(t, "acc")
	closed.archive(t, "acc", "ts/h/2", 1, 1_700_000_000_000)
	var got rows
	getJSON(t, closed.app, "/orders?status=his&limit=10", &got)
	if len(got.Items) != 1 || got.Items[0].OrderRef != "ts/h/2" || got.Items[0].ID == 4527000002 {
		t.Fatalf("closed = %+v", got.Items)
	}

	// the open projection of the same lot, as the execution account holds it before the close
	live := newHistoryFixture(t, "acc")
	live.deps.Orders.SetTask("acc", &ormo.BotTask{ID: -1})
	open, lock := live.deps.Orders.GetOpenODs("acc")
	lock.Lock()
	open[4527000002] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 4527000002, Symbol: "A/USDT", Status: ormo.InOutStatusFullEnter},
		Info: map[string]any{"shared_lot": "ts/h/2"}}
	lock.Unlock()
	got = rows{}
	getJSON(t, live.app, "/orders?status=open&limit=10", &got)
	if len(got.Items) != 1 || got.Items[0].OrderRef != "ts/h/2" {
		t.Fatalf("open = %+v", got.Items)
	}
}
