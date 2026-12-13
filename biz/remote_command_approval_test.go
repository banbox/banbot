package biz

import (
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func TestMCPApprovalOutcome(t *testing.T) {
	service, _, _, cmd := remoteOpsFixture(t)
	service.deps.Core.SetEnv(core.EnvDryRun)
	cmd.Action, cmd.Source, cmd.Principal, cmd.Idempotency = RemoteActionSetEntryPause, RemoteSourceMCP, "requester", "pause"
	cmd.Enable, cmd.DisableHours = true, 0
	if _, ok := service.MCPApprovalOutcome(cmd); ok {
		t.Fatal("unexpected outcome before dispatch")
	}
	allow := func() *errs.Error { return nil }
	result, err := service.DispatchApprovedMCP(cmd, "approval-1", nil, allow, allow,
		func(RemoteMCPDispatchState) *errs.Error { return nil })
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
	for _, mutate := range []func(*RemoteCommand){
		func(c *RemoteCommand) { c.Source = RemoteSourceWeb },
		func(c *RemoteCommand) { c.Principal = "other" },
		func(c *RemoteCommand) { c.Account = "other" },
		func(c *RemoteCommand) { c.Action = RemoteActionCloseOrder },
		func(c *RemoteCommand) { c.Idempotency = "other" },
	} {
		other := cmd
		mutate(&other)
		if _, ok := service.MCPApprovalOutcome(other); ok {
			t.Fatalf("outcome leaked across command keys: %+v", other)
		}
	}
	key := remoteCommandKey{cmd.Source, cmd.Principal, cmd.Account, cmd.Action, cmd.Idempotency}
	service.seen[key] = remoteCommandOutcome{result: RemoteCommandResult{Submitted: true}, err: errs.NewMsg(core.ErrRunTime, "partial")}
	if _, ok := service.MCPApprovalOutcome(cmd); ok {
		t.Fatal("outcome with an error was treated as successful")
	}
}

func TestMCPApprovalHubEvidence(t *testing.T) {
	const id = "approval/exit/42"
	exit := &hubFrozenCommand{Exit: &execution.TimeSeriesExitCommand{Strategy: "binding", ID: id, OrderID: 42}}
	manager := &HubOrderMgr{
		config:  HubOrderBridgeConfig{Bridge: SharedOrderBridgeConfig{Strategies: map[string]SharedStrategyBinding{"name": {ID: "binding"}}}},
		journal: hubOrderJournal{Commands: map[string]*hubFrozenCommand{"binding/exit/" + id: exit}},
	}
	check := func(orderID int64, status string) {
		t.Helper()
		got, ok := manager.mcpApprovalEvidence("name", id, orderID)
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
	exit.Results = []execution.TimeSeriesExitResult{{OrderID: 42}}
	check(42, "hub_acknowledged")
}

func TestApprovedMCPRejectsExpiredJobMutation(t *testing.T) {
	for _, action := range []string{RemoteActionForceEnter, RemoteActionSetJobParams, RemoteActionSetJobEnabled} {
		t.Run(action, func(t *testing.T) {
			service, job, manager, cmd := remoteOpsFixture(t)
			service.deps.Core.SetEnv(core.EnvDryRun)
			cmd.Action, cmd.Source, cmd.Principal, cmd.Idempotency = action, RemoteSourceMCP, "requester", "job"
			cmd.Entry = RemoteEntry{Side: "long", Cost: 50}
			cmd.Params = map[string]float64{"period": 6}
			callbacks := 0
			job.Strat.OnPostApi = func(*core.ApiClient, map[string]any, map[string]map[string]*strat.StratJob) error {
				callbacks++
				return nil
			}
			expired := errs.NewMsg(errs.CodeParamInvalid, "approval expired")
			allow := func() *errs.Error { return nil }
			result, err := service.DispatchApprovedMCP(cmd, "test", nil, allow, allow,
				func(state RemoteMCPDispatchState) *errs.Error {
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
	service.deps.Core.SetEnv(core.EnvDryRun)
	cmd.Action, cmd.Source, cmd.Principal, cmd.Idempotency = RemoteActionSetEntryPause, RemoteSourceMCP, "requester", "resume"
	cmd.Enable, cmd.DisableHours = true, 0
	stale := errs.NewMsg(errs.CodeParamInvalid, "pause changed")
	result, err := service.DispatchApprovedMCP(cmd, "test", nil, func() *errs.Error {
		service.deps.Core.SetNoEnterUntil(cmd.Account, 500000)
		return nil
	}, func() *errs.Error { return nil }, func(state RemoteMCPDispatchState) *errs.Error {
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
	for _, action := range []string{RemoteActionCloseOrder, RemoteActionForceEnter, RemoteActionSetJobParams,
		RemoteActionSetJobEnabled, RemoteActionSetEntryPause} {
		t.Run(action, func(t *testing.T) {
			service, job, manager, cmd := remoteOpsFixture(t)
			service.deps.Core.SetEnv(core.EnvDryRun)
			cmd.Action, cmd.Source, cmd.Principal = action, RemoteSourceMCP, "requester"
			var closeIDs []int64
			hold := func(write func()) {
				state := service.jobControlState(cmd.Account, cmd.Job, job)
				state.mu.Lock()
				defer state.mu.Unlock()
				write()
			}
			var closeManager *closeAllRecorder
			switch action {
			case RemoteActionCloseOrder:
				service.deps.Orders = ormo.NewOrderState()
				orders, lock := service.deps.Orders.GetOpenODs(cmd.Account)
				cmd.OrderID, closeIDs = 1, []int64{1}
				orders[1] = &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 1}, Enter: &ormo.ExOrder{Filled: 1}}
				closeManager = &closeAllRecorder{}
				service.deps.Trading.SetOrderManager(cmd.Account, closeManager)
				hold = func(write func()) {
					lock.Lock()
					defer lock.Unlock()
					write()
				}
			case RemoteActionSetEntryPause:
				hold = func(write func()) {
					service.deps.Core.UpdateNoEnterUntil(cmd.Account, func(int64) (int64, bool) {
						write()
						return 0, false
					})
				}
			}
			callbacks := 0
			job.Strat.OnPostApi = func(*core.ApiClient, map[string]any, map[string]map[string]*strat.StratJob) error {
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
				func(RemoteMCPDispatchState) *errs.Error {
					t.Error("locked boundary ran after denial")
					return nil
				})
			if action == RemoteActionCloseOrder {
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
			approval := &remoteMCPApproval{admit: func() *errs.Error {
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
			err := approval.lockBoundary(&lock)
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
	cmd := RemoteCommand{approval: &remoteMCPApproval{id: "test"}}
	order := &ormo.InOutOrder{IOrder: &ormo.IOrder{ID: 42, Short: true}, Enter: &ormo.ExOrder{Filled: 4},
		Exit: &ormo.ExOrder{Filled: 1}}
	req := approvedCloseRequest(cmd, order.ID, order)
	if req == nil || req.Amount != 3 || req.Dirt != core.OdDirtShort || !req.FilledOnly || req.UnFillOnly {
		t.Fatalf("expected a capped short reduction, got %+v", req)
	}
	order.Exit.Filled = 4
	req = approvedCloseRequest(cmd, order.ID, order)
	if req == nil || req.Amount != 0 || !req.UnFillOnly || req.FilledOnly {
		t.Fatalf("expected a cancellation-only request, got %+v", req)
	}
}
