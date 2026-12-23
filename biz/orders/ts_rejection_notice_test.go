package orders

import (
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
)

// A manual entry refused after submission reaches the dashboard watching the account's orders.
func TestRejectedManualEntryIsPublishedToTheDashboard(t *testing.T) {
	trading := biz.NewTradingState()
	changes, stop := trading.SubscribeDashboardChanges("acc", true, false)
	defer stop()
	m := &TSOrderMgr{Deps: &biz.RuntimeDeps{Trading: trading, DefaultAccount: "acc"}}
	m.reportEntryRejected(&ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 7, Symbol: "BTC", Strategy: "s", EnterTag: core.EnterTagUserOpen}}, "insufficient_funds")
	select {
	case change := <-changes:
		if change.OrderID != 7 || change.Rejected == nil || change.Rejected.Code != "insufficient_funds" || change.Rejected.Symbol != "BTC" {
			t.Fatalf("change %+v", change)
		}
	default:
		t.Fatal("nothing published")
	}
}
