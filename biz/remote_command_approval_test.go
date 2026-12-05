package biz

import (
	"testing"

	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/execution"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"
)

func TestMCPApprovalOutcome(t *testing.T) {
	service, _, _, cmd := remoteOpsFixture(t)
	service.deps.Core.SetRunEnv(core.RunEnvDryRun)
	cmd.Action, cmd.Source, cmd.Principal, cmd.Idempotency = RemoteActionSetEntryPause, RemoteSourceMCP, "requester", "pause"
	cmd.Enable, cmd.DisableHours = true, 0
	if _, ok := service.MCPApprovalOutcome(cmd); ok {
		t.Fatal("unexpected outcome before dispatch")
	}
	result, err := service.DispatchApprovedMCP(cmd, "approval-1", nil, func() *errs.Error { return nil },
		func(RemoteMCPDispatchState) *errs.Error { return nil })
	if err != nil || result == nil {
		t.Fatalf("dispatch: %+v, %v", result, err)
	}
	cmd.Actor = "different-client"
	outcome, ok := service.MCPApprovalOutcome(cmd)
	if !ok || *outcome != result.RemoteCommandResult {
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
			service.deps.Core.SetRunEnv(core.RunEnvDryRun)
			cmd.Action, cmd.Source, cmd.Principal, cmd.Idempotency = action, RemoteSourceMCP, "requester", "job"
			cmd.Entry = RemoteEntry{Side: "long", Cost: 50}
			cmd.Params = map[string]float64{"period": 6}
			callbacks := 0
			job.Strat.OnPostApi = func(*core.ApiClient, map[string]any, map[string]map[string]*strat.StratJob) error {
				callbacks++
				return nil
			}
			expired := errs.NewMsg(errs.CodeParamInvalid, "approval expired")
			result, err := service.DispatchApprovedMCP(cmd, "test", nil, func() *errs.Error { return nil },
				func(state RemoteMCPDispatchState) *errs.Error {
					if state.Job == nil || !state.Job.Enabled {
						t.Fatal("expected a current job snapshot at the boundary")
					}
					return expired
				})
			if result != nil || err != expired || callbacks != 0 || manager.entries.Load() != 0 ||
				job.PendingEntryCount() != 0 || job.ExecutionSnapshot().MaxOpenLong != 3 {
				t.Fatalf("expired dispatch changed job state: result=%+v err=%v callbacks=%d", result, err, callbacks)
			}
		})
	}
}

func TestApprovedMCPResumeChecksPauseAtMutation(t *testing.T) {
	service, _, _, cmd := remoteOpsFixture(t)
	service.deps.Core.SetRunEnv(core.RunEnvDryRun)
	cmd.Action, cmd.Source, cmd.Principal, cmd.Idempotency = RemoteActionSetEntryPause, RemoteSourceMCP, "requester", "resume"
	cmd.Enable, cmd.DisableHours = true, 0
	stale := errs.NewMsg(errs.CodeParamInvalid, "pause changed")
	result, err := service.DispatchApprovedMCP(cmd, "test", nil, func() *errs.Error {
		service.deps.Core.SetNoEnterUntil(cmd.Account, 500000)
		return nil
	}, func(state RemoteMCPDispatchState) *errs.Error {
		if state.EntryUntilMS != 0 {
			return stale
		}
		return nil
	})
	if result != nil || err != stale || service.EntryPauseUntil(cmd.Account) != 500000 {
		t.Fatalf("resume overwrote a newer pause: result=%+v err=%v", result, err)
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
