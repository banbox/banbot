package orders

import (
	"testing"
	"time"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

type closeAllRecorder struct {
	acct.IOrderMgr
	closed []int64
	failID int64
}

func (m *closeAllRecorder) ExitOrder(od *ormo.InOutOrder, _ *strat.ExitReq) (*ormo.InOutOrder, *errs.Error) {
	m.closed = append(m.closed, od.ID)
	if od.ID == m.failID {
		return nil, errs.NewMsg(errs.CodeRunTime, "submission was not confirmed")
	}
	return od, nil
}

func TestRemoteCloseAllPartialFailureReplaysOriginalOutcome(t *testing.T) {
	orders := ormo.NewOrderState()
	open, lock := orders.GetOpenODs("acc")
	add := func(id int64) {
		lock.Lock()
		defer lock.Unlock()
		open[id] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Status: ormo.InOutStatusFullEnter}}
	}
	add(1)
	add(2)
	trading := biz.NewTradingState()
	manager := &closeAllRecorder{failID: 2}
	trading.SetOrderManager("acc", manager)
	svc := control.NewRemoteCommandService(&biz.RuntimeDeps{
		Env:    &rtenv.Env{},
		Orders: orders, Trading: trading, Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}})})
	now := time.Unix(1, 0)
	svc.Now = func() time.Time { return now }
	cmd := control.RemoteCommand{Source: control.RemoteSourceWeb, Actor: "user", Account: "acc", All: true, Confirmed: true, Idempotency: "close"}
	withoutApproval := cmd
	withoutApproval.Source = control.RemoteSourceMCP
	if result, err := svc.CloseOrders(withoutApproval); result != nil || err == nil || len(manager.closed) != 0 {
		t.Fatalf("unapproved MCP command = %+v, %v, calls = %v", result, err, manager.closed)
	}

	first, firstErr := svc.CloseOrders(cmd)
	if firstErr == nil || first == nil || first.CloseNum != 1 || first.FailNum != 1 || !first.Submitted || first.Idempotent {
		t.Fatalf("first close = %+v, %v", first, firstErr)
	}
	add(3)
	now = now.Add(time.Second)
	replay, replayErr := svc.CloseOrders(cmd)
	if replayErr != firstErr || replay == nil || !replay.Idempotent || replay.CloseNum != 1 || replay.FailNum != 1 || !replay.Submitted || len(manager.closed) != 2 {
		t.Fatalf("replay = %+v, %v, calls = %v", replay, replayErr, manager.closed)
	}
	changed := cmd
	changed.All = false
	changed.OrderID = 3
	if result, err := svc.CloseOrders(changed); result != nil || err == nil || err.Code != errs.CodeParamInvalid {
		t.Fatalf("same key different target = %+v, %v", result, err)
	}
	changed.Idempotency = "new-close"
	if result, err := svc.CloseOrders(changed); err != nil || result == nil || result.CloseNum != 1 || result.Idempotent || len(manager.closed) != 3 || manager.closed[2] != 3 {
		t.Fatalf("new command = %+v, %v, calls = %v", result, err, manager.closed)
	}
}

func TestRemoteCloseSingleRetriesOnlyBeforeDispatch(t *testing.T) {
	orders := ormo.NewOrderState()
	trading := biz.NewTradingState()
	manager := &closeAllRecorder{failID: 1}
	trading.SetOrderManager("acc", manager)
	svc := control.NewRemoteCommandService(&biz.RuntimeDeps{
		Env:    &rtenv.Env{},
		Orders: orders, Trading: trading, Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}})})
	now := time.Unix(1, 0)
	svc.Now = func() time.Time { return now }
	cmd := control.RemoteCommand{Source: control.RemoteSourceWeb, Account: "acc", OrderID: 1, Confirmed: true}
	if result, err := svc.CloseOrders(cmd); result != nil || err == nil || len(manager.closed) != 0 {
		t.Fatalf("preflight = %+v, %v, calls = %v", result, err, manager.closed)
	}
	open, lock := orders.GetOpenODs("acc")
	lock.Lock()
	open[1] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1, Status: ormo.InOutStatusFullEnter}}
	lock.Unlock()
	now = now.Add(time.Second)
	first, firstErr := svc.CloseOrders(cmd)
	if firstErr == nil || first == nil || first.CloseNum != 0 || first.FailNum != 1 || first.Submitted || first.Idempotent {
		t.Fatalf("failed dispatch = %+v, %v", first, firstErr)
	}
	replay, replayErr := svc.CloseOrders(cmd)
	if replayErr != firstErr || replay == nil || !replay.Idempotent || replay.FailNum != 1 || len(manager.closed) != 1 {
		t.Fatalf("replay = %+v, %v, calls = %v", replay, replayErr, manager.closed)
	}
}

// Execution-backed managers keep terminal projections in the open-order
// registry; close-all must neither count nor exit them.
func TestRemoteCloseAllSkipsTerminalProjections(t *testing.T) {
	orders := ormo.NewOrderState()
	open, lock := orders.GetOpenODs("acc")
	lock.Lock()
	for id, status := range map[int64]int64{1: ormo.InOutStatusFullEnter, 2: ormo.InOutStatusPartExit, 3: ormo.InOutStatusFullExit, 4: ormo.InOutStatusDelete} {
		open[id] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: id, Status: status, Strategy: "s"}}
	}
	lock.Unlock()
	trading := biz.NewTradingState()
	recorder := &closeAllRecorder{}
	trading.SetOrderManager("acc", recorder)
	svc := control.NewRemoteCommandService(&biz.RuntimeDeps{
		Env:    &rtenv.Env{},
		Orders: orders, Trading: trading, Accounts: rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}})})
	res, err := svc.CloseOrders(control.RemoteCommand{Source: control.RemoteSourceWeb, Actor: "u", Account: "acc", All: true, Confirmed: true})
	if err != nil || res == nil {
		t.Fatal(res, err)
	}
	if res.CloseNum != 2 || res.FailNum != 0 || len(recorder.closed) != 2 {
		t.Fatalf("closed terminal projections: res=%+v exited=%v", res, recorder.closed)
	}
	for _, id := range recorder.closed {
		if id == 3 || id == 4 {
			t.Fatal("terminal order was exited", id)
		}
	}
}
