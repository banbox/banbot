package entry

import (
	"context"
	"errors"
	"testing"

	acct "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/biz/orders"

	runtimepkg "github.com/banbox/banbot/runtime"
)

// The embedded production time-series account always builds the Hub order
// manager; there is no configuration that selects another facade.
func TestTimeSeriesExecutionAccountAlwaysBuildsHubOrderMgr(t *testing.T) {
	session, snapshot, c, binding, _ := timeSeriesAccountStartupFixture(t)
	var manager acct.IOrderMgr
	stop := context.Canceled
	err := session.runTimeSeriesExecutionAccount(context.Background(), snapshot, c, binding, func(_ context.Context, trader *runtimepkg.LiveShell) error {
		manager = trader.RuntimeDependencies().Trading.OrderManager(c.AccountID)
		return stop
	})
	if !errors.Is(err, stop) {
		t.Fatalf("startup not reached: %v", err)
	}
	if _, ok := manager.(*orders.HubOrderMgr); !ok {
		t.Fatalf("built %T, want *orders.HubOrderMgr", manager)
	}
}
