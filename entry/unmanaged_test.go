package entry

import (
	"errors"
	"testing"

	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/orm/ormo"
	runtimepkg "github.com/banbox/banbot/runtime"
	"github.com/banbox/banexg/errs"
)

// A run that fails while it holds positions says so; a clean stop or an empty book keeps the failure as it is.
func TestUnmanagedPositionsMarksOnlyAFailureWithPositions(t *testing.T) {
	rt := &runtimepkg.Runtime{Orders: ormo.NewOrderState()}
	failure := errs.NewMsg(errs.CodeNetFail, "unexpected EOF")
	if got := unmanagedPositions(rt, "default", failure); got != error(failure) {
		t.Fatalf("a failure without positions changed: %v", got)
	}
	orders, lock := rt.Orders.GetOpenODs("default")
	lock.Lock()
	orders[1] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Status: ormo.InOutStatusFullEnter}, Enter: &ormo.ExOrder{Filled: 1, Amount: 1}}
	lock.Unlock()
	if got := unmanagedPositions(rt, "default", nil); got != nil {
		t.Fatalf("a clean stop became a failure: %v", got)
	}
	got := unmanagedPositions(rt, "default", failure)
	var unmanaged *exacct.UnmanagedPositionsError
	if !errors.As(got, &unmanaged) || unmanaged.Positions != 1 || !errors.Is(got, failure) {
		t.Fatalf("got %v", got)
	}
}
