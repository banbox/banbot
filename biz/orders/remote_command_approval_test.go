package orders

import (
	exacct "github.com/banbox/banbot/execution/account"
	"github.com/banbox/banbot/strat/engine"

	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func TestMCPApprovalOutcome(t *testing.T) {
	service, _, _, cmd := remoteOpsFixture(t)
	service.Deps.Core.SetEnv(core.EnvDryRun)
	cmd.Action, cmd.Source, cmd.Principal, cmd.Idempotency = control.RemoteActionSetEntryPause, control.RemoteSourceMCP, "requester", "pause"
	cmd.Enable, cmd.DisableHours = true, 0
	if _, ok := service.MCPApprovalOutcome(cmd); ok {
		t.Fatal("unexpected outcome before dispatch")
	}
	allow := func() *errs.Error { return nil }
	result, err := service.DispatchApprovedMCP(cmd, "approval-1", nil, allow, allow,
		func(control.RemoteMCPDispatchState) *errs.Error { return nil })
	if err != nil || result == nil {
		t.Fatalf("dispatch: %+v, %v", result, err)
	}
	cmd.Actor = "different-client"
	outcome, ok := service.MCPApprovalOutcome(cmd)
	if !ok || !reflect.DeepEqual(*outcome, result.RemoteCommandResult) {
		t.Fatalf("outcome: %+v, %v", outcome, ok)
	}
	outcome.FailNum = 99
	if got, ok := service.MCPApprovalOutcome(cmd); !ok || got.FailNum != 0 {
		t.Fatalf("outcome was not copied: %+v, %v", got, ok)
	}
	for _, mutate := range []func(*control.RemoteCommand){
		func(c *control.RemoteCommand) { c.Source = control.RemoteSourceWeb },
		func(c *control.RemoteCommand) { c.Principal = "other" },
		func(c *control.RemoteCommand) { c.Account = "other" },
		func(c *control.RemoteCommand) { c.Action = control.RemoteActionCloseOrder },
		func(c *control.RemoteCommand) { c.Idempotency = "other" },
	} {
		other := cmd
		mutate(&other)
		if _, ok := service.MCPApprovalOutcome(other); ok {
			t.Fatalf("outcome leaked across command keys: %+v", other)
		}
	}
	key := control.NewRemoteCommandKey(cmd.Source, cmd.Principal, cmd.Account, cmd.Action, cmd.Idempotency)
	service.Seen[key] = control.RemoteCommandOutcome{Result: control.RemoteCommandResult{Submitted: true}, Err: errs.NewMsg(core.ErrRunTime, "partial")}
	if _, ok := service.MCPApprovalOutcome(cmd); ok {
		t.Fatal("outcome with an error was treated as successful")
	}
}

func TestMCPApprovalHubEvidence(t *testing.T) {
	const id = "approval/exit/42"
	exit := &HubFrozenCommand{Exit: &exacct.TimeSeriesExitCommand{Strategy: "binding", ID: id, OrderID: 42}}
	manager := &TSOrderMgr{
		Config:  biz.HubOrderBridgeConfig{Bridge: biz.SharedOrderBridgeConfig{Strategies: map[string]biz.SharedStrategyBinding{"name": {ID: "binding"}}}},
		Journal: HubOrderJournal{Commands: map[string]*HubFrozenCommand{"binding/exit/" + id: exit}},
	}
	check := func(orderID int64, status string) {
		t.Helper()
		got, ok := manager.McpApprovalEvidence("name", id, orderID)
		if ok != (status != "") || ok && got.Status != status {
			t.Fatalf("evidence for order %d: %+v, %v, want %q", orderID, got, ok, status)
		}
	}
	check(43, "")
	check(42, "hub_pending")
	exit.Done = true
	check(42, "")
	exit.Rejected = true
	check(42, "hub_rejected")
	exit.Rejected = false
	exit.Results = []exacct.TimeSeriesExitResult{{OrderID: 42}}
	check(42, "hub_acknowledged")
}

func TestApprovedMCPRejectsExpiredJobMutation(t *testing.T) {
	for _, action := range []string{control.RemoteActionForceEnter, control.RemoteActionSetJobParams, control.RemoteActionSetJobEnabled} {
		t.Run(action, func(t *testing.T) {
			service, job, manager, cmd := remoteOpsFixture(t)
			service.Deps.Core.SetEnv(core.EnvDryRun)
			cmd.Action, cmd.Source, cmd.Principal, cmd.Idempotency = action, control.RemoteSourceMCP, "requester", "job"
			cmd.Entry = control.RemoteEntry{Side: "long", Cost: 50}
			cmd.Params = map[string]float64{"period": 6}
			callbacks := 0
			job.Strat.OnPostApi = func(*strat.ApiCaller, map[string]any, map[string]map[string]*strat.StratJob) error {
				callbacks++
				return nil
			}
			expired := errs.NewMsg(errs.CodeParamInvalid, "approval expired")
			allow := func() *errs.Error { return nil }
			result, err := service.DispatchApprovedMCP(cmd, "test", nil, allow, allow,
				func(state control.RemoteMCPDispatchState) *errs.Error {
					if state.Job == nil || !state.Job.Enabled {
						t.Fatal("expected a current job snapshot at the boundary")
					}
					return expired
				})
			if result != nil || err != expired || callbacks != 0 || manager.entries.Load() != 0 ||
				engine.Of(job).PendingEntryCount() != 0 || engine.Of(job).ExecutionSnapshot().MaxOpenLong != 3 {
				t.Fatalf("expired dispatch changed job state: result=%+v err=%v callbacks=%d", result, err, callbacks)
			}
		})
	}
}

func TestApprovedMCPResumeChecksPauseAtMutation(t *testing.T) {
	service, _, _, cmd := remoteOpsFixture(t)
	service.Deps.Core.SetEnv(core.EnvDryRun)
	cmd.Action, cmd.Source, cmd.Principal, cmd.Idempotency = control.RemoteActionSetEntryPause, control.RemoteSourceMCP, "requester", "resume"
	cmd.Enable, cmd.DisableHours = true, 0
	stale := errs.NewMsg(errs.CodeParamInvalid, "pause changed")
	result, err := service.DispatchApprovedMCP(cmd, "test", nil, func() *errs.Error {
		service.Deps.Core.SetNoEnterUntil(cmd.Account, 500000)
		return nil
	}, func() *errs.Error { return nil }, func(state control.RemoteMCPDispatchState) *errs.Error {
		if state.EntryUntilMS != 0 {
			return stale
		}
		return nil
	})
	if result != nil || err != stale || service.EntryPauseUntil(cmd.Account) != 500000 {
		t.Fatalf("resume overwrote a newer pause: result=%+v err=%v", result, err)
	}
}

func TestApprovedMCPMarkerReadAllowsTradingLock(t *testing.T) {
	for _, action := range []string{control.RemoteActionCloseOrder, control.RemoteActionForceEnter, control.RemoteActionSetJobParams,
		control.RemoteActionSetJobEnabled, control.RemoteActionSetEntryPause} {
		t.Run(action, func(t *testing.T) {
			service, job, manager, cmd := remoteOpsFixture(t)
			service.Deps.Core.SetEnv(core.EnvDryRun)
			cmd.Action, cmd.Source, cmd.Principal = action, control.RemoteSourceMCP, "requester"
			var closeIDs []int64
			hold := func(write func()) {
				state := service.JobControlState(cmd.Account, cmd.Job, job)
				state.Mu.Lock()
				defer state.Mu.Unlock()
				write()
			}
			var closeManager *closeAllRecorder
			switch action {
			case control.RemoteActionCloseOrder:
				service.Deps.Orders = ormo.NewOrderState()
				orders, lock := service.Deps.Orders.GetOpenODs(cmd.Account)
				cmd.OrderID, closeIDs = 1, []int64{1}
				orders[1] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1}, Enter: &ormo.ExOrder{Filled: 1}}
				closeManager = &closeAllRecorder{}
				service.Deps.Trading.SetOrderManager(cmd.Account, closeManager)
				hold = func(write func()) {
					lock.Lock()
					defer lock.Unlock()
					write()
				}
			case control.RemoteActionSetEntryPause:
				hold = func(write func()) {
					service.Deps.Core.UpdateNoEnterUntil(cmd.Account, func(int64) (int64, bool) {
						write()
						return 0, false
					})
				}
			}
			callbacks := 0
			job.Strat.OnPostApi = func(*strat.ApiCaller, map[string]any, map[string]map[string]*strat.StratJob) error {
				callbacks++
				return nil
			}
			marker := filepath.Join(t.TempDir(), "mcp-approvals.block")
			denied := errs.NewMsg(errs.CodeParamInvalid, "marker present")
			admit := func() *errs.Error {
				done := make(chan error, 1)
				go func() {
					var err error
					hold(func() { err = os.WriteFile(marker, nil, 0600) })
					done <- err
				}()
				select {
				case err := <-done:
					if err != nil {
						t.Fatal(err)
					}
				case <-time.After(2 * time.Second):
					t.Fatal("trading lock held during final marker read")
				}
				if _, err := os.Lstat(marker); err != nil {
					t.Fatal(err)
				}
				return denied
			}
			result, err := service.DispatchApprovedMCP(cmd, "test", closeIDs, func() *errs.Error { return nil }, admit,
				func(control.RemoteMCPDispatchState) *errs.Error {
					t.Error("locked boundary ran after denial")
					return nil
				})
			if action == control.RemoteActionCloseOrder {
				if err == nil || result == nil || result.FailNum != 1 || result.CloseNum != 0 || len(closeManager.closed) != 0 {
					t.Fatalf("blocked close: result=%+v err=%v exits=%v", result, err, closeManager.closed)
				}
			} else if result != nil || err != denied || callbacks != 0 || manager.entries.Load() != 0 ||
				engine.Of(job).PendingEntryCount() != 0 || engine.Of(job).ExecutionSnapshot().MaxOpenLong != 3 || service.EntryPauseUntil(cmd.Account) != 0 {
				t.Fatalf("blocked dispatch: result=%+v err=%v callbacks=%d", result, err, callbacks)
			}
		})
	}
}

type mcpBoundaryTestLock struct {
	sync.Mutex
	beforeTry func()
	afterTry  func()
}

func (l *mcpBoundaryTestLock) TryLock() bool {
	l.beforeTry()
	locked := l.Mutex.TryLock()
	l.afterTry()
	return locked
}

func TestApprovedMCPMarkerSampleOrdering(t *testing.T) {
	for _, contend := range []bool{false, true} {
		name := "sample wins"
		if contend {
			name = "retry observes block"
		}
		t.Run(name, func(t *testing.T) {
			marker := filepath.Join(t.TempDir(), "mcp-approvals.block")
			denied := errs.NewMsg(errs.CodeParamInvalid, "marker present")
			reads := 0
			approval := &control.RemoteMCPApproval{Admit: func() *errs.Error {
				reads++
				if _, err := os.Lstat(marker); !errors.Is(err, os.ErrNotExist) {
					return denied
				}
				return nil
			}}
			var lock mcpBoundaryTestLock
			written := make(chan error, 1)
			release := make(chan struct{})
			released := make(chan struct{})
			lock.afterTry = func() {
				close(release)
				<-released
			}
			lock.beforeTry = func() {
				lock.beforeTry = func() { t.Fatal("unexpected second lock attempt") }
				go func() {
					defer close(released)
					if contend {
						lock.Lock()
						defer lock.Unlock()
					}
					written <- os.WriteFile(marker, nil, 0600)
					<-release
				}()
				if err := <-written; err != nil {
					lock.afterTry()
					t.Fatal(err)
				}
			}
			err := approval.LockBoundary(&lock)
			if err == nil {
				lock.Unlock()
			}
			if contend && (err != denied || reads != 2) || !contend && (err != nil || reads != 1) {
				t.Fatalf("admission error=%v reads=%d", err, reads)
			}
		})
	}
}

func TestApprovedMCPCloseRequestCapsReduction(t *testing.T) {
	cmd := control.RemoteCommand{Approval: &control.RemoteMCPApproval{Id: "test"}}
	order := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 42, Short: true}, Enter: &ormo.ExOrder{Filled: 4},
		Exit: &ormo.ExOrder{Filled: 1}}
	req := control.ApprovedCloseRequest(cmd, order.ID, order)
	if req == nil || req.Amount != 3 || req.Dirt != core.OdDirtShort || !req.FilledOnly || req.UnFillOnly {
		t.Fatalf("expected a capped short reduction, got %+v", req)
	}
	order.Exit.Filled = 4
	req = control.ApprovedCloseRequest(cmd, order.ID, order)
	if req == nil || req.Amount != 0 || !req.UnFillOnly || req.FilledOnly {
		t.Fatalf("expected a cancellation-only request, got %+v", req)
	}
}
