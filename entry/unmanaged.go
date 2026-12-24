package entry

import (
	"context"
	"errors"
	"time"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/execution/ledger"
	"github.com/banbox/banbot/internal/botlease"
	rpc "github.com/banbox/banbot/notify/channel"
	"github.com/banbox/banbot/orm/ormo"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/log"
	"go.uber.org/zap"
)

// unmanagedPositions marks the failure that ends a run which still holds positions, so the fatal report and the
// owner's notification say that nothing watches them any more. A clean stop (err == nil) is left as it is.
func unmanagedPositions(rt *runtimepkg.Runtime, account string, err error) error {
	if err == nil || rt == nil || rt.Orders == nil || botlease.Process().Superseded() {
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
	return reportUnmanaged(rt, account, held, err)
}

// unmanagedLots is unmanagedPositions for a robot whose positions are the lots of its account ledger (factor and
// mixed runs): read them while the owner is still there.
func unmanagedLots(ctx context.Context, rt *runtimepkg.Runtime, account string, snapshot func(context.Context) (ledger.AccountSnapshot, error), err error) error {
	if err == nil || cleanStop(ctx, err) || botlease.Process().Superseded() {
		return err
	}
	read, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
	defer cancel()
	state, readErr := snapshot(read)
	if readErr != nil {
		// the supervisor of the run counts the ledger itself (live_supervise.go)
		log.Warn("open positions of the ending run cannot be read", zap.String("account", account), zap.Error(readErr))
		return err
	}
	held := 0
	for _, lot := range state.Lots {
		if lot.SignedSteps != 0 {
			held++
		}
	}
	return reportUnmanaged(rt, account, held, err)
}

// cleanStop reports a run that ended only because it was told to.
func cleanStop(ctx context.Context, err error) bool {
	return ctx.Err() != nil && onlyCanceled(err)
}

func onlyCanceled(err error) bool {
	switch joined := err.(type) {
	case nil:
		return true
	case interface{ Unwrap() []error }:
		for _, inner := range joined.Unwrap() {
			if !onlyCanceled(inner) {
				return false
			}
		}
		return true
	}
	return errors.Is(err, context.Canceled)
}

func reportUnmanaged(rt *runtimepkg.Runtime, account string, held int, err error) error {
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
