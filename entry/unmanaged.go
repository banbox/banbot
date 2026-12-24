package entry

import (
	exacct "github.com/banbox/banbot/execution/account"
	rpc "github.com/banbox/banbot/notify/channel"
	"github.com/banbox/banbot/orm/ormo"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// unmanagedPositions marks the failure that ends a run which still holds positions, so the fatal report and the
// owner's notification say that nothing watches them any more. A clean stop (err == nil) is left as it is.
func unmanagedPositions(rt *runtimepkg.Runtime, account string, err error) error {
	if err == nil || rt == nil || rt.Orders == nil {
		return err
	}
	held := 0
	orders, lock := rt.Orders.GetOpenODs(account)
	lock.Lock()
	for _, od := range orders {
		if od.Status < ormo.InOutStatusFullExit && od.HoldAmount() > 0 {
			held++
		}
	}
	lock.Unlock()
	if held == 0 {
		return err
	}
	unmanaged := &exacct.UnmanagedPositionsError{Positions: held, Err: err}
	log.Error("the run is ending with open positions: they are now UNMANAGED", zap.String("account", account),
		zap.Int("positions", held), zap.Error(err))
	if notifier := rt.Notifier(); notifier != nil {
		notifier.Post(map[string]interface{}{"type": rpc.MsgTypeStatus, "account": account, "status": unmanaged.Error()})
	}
	return unmanaged
}
