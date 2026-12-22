package orders

import (
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/strat/engine"

	acct "github.com/banbox/banbot/biz/account"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	ormCatalog "github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg/errs"

	ta "github.com/banbox/banta"
)

type remoteTestManager struct {
	acct.IOrderMgr
	entries atomic.Int32
	fail    bool
}

func (m *remoteTestManager) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	entries, _ := engine.Of(job).DrainOrderRequests()
	m.entries.Add(int32(len(entries)))
	if m.fail {
		return nil, nil, errs.NewMsg(core.ErrRunTime, "connection closed after dispatch")
	}
	return nil, nil, nil
}

func remoteOpsFixture(t *testing.T) (*control.RemoteCommandService, *strat.StratJob, *remoteTestManager, control.RemoteCommand) {
	t.Helper()
	dir := t.TempDir()
	deps := &biz.RuntimeDeps{
		Env: &rtenv.Env{Core: &core.State{}, Clock: btime.NewClockState(true, nil), Config: config.NewSpecWithDirs(&config.Config{Name: "remote-ops"}, dir, "")},

		Trading:    biz.NewTradingState(),
		Strategies: engine.NewState(),
		Accounts:   rtenv.NewAccountBook(map[string]*config.AccountConfig{"acc": {}, "no-trade": {NoTrade: true}, "read-only": {}}),
	}
	deps.Clock.SetTimeMS(123000)
	jobID := control.RemoteJobID{Pair: "BTC/USDT:USDT", Sid: 5, TF: "1m", Strategy: "ts"}
	env, err := ta.NewBarEnv("fixture", "linear", jobID.Pair, jobID.TF)
	if err != nil {
		t.Fatal(err)
	}
	if err := env.OnBar(60000, 100, 101, 99, 100, 1000, 100000, 500, 50); err != nil {
		t.Fatal(err)
	}
	policy := &config.RunPolicyConfig{}
	policy.DefInt("period", 5, &core.Param{Min: 1, Max: 20})
	job := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Policy: policy,
			Spec: strat.Spec{
				Name: jobID.Strategy,
			},
		}, TimeFrame: jobID.TF, Env: env,
		Ins: &orm.Instrument{ID: jobID.Sid, Scope: "fixture", Symbol: jobID.Pair, Kind: orm.KindPerp}, Account: "acc",
	}
	engine.Of(job).BindRuntimeState(deps.Strategies, deps.Core, deps.Clock)
	engine.Of(job).SetOpenLimits(3, -1)
	deps.Strategies.SetJobMap("acc", strat.Key(job.Ins, jobID.TF), map[string]*strat.StratJob{jobID.Strategy: job})
	manager := &remoteTestManager{}
	deps.Trading.SetOrderManager("acc", manager)
	service := control.NewRemoteCommandService(deps)
	t.Cleanup(deps.Core.Stop)
	service.Now = func() time.Time { return time.Unix(1, 0) }
	command := control.RemoteCommand{
		Source: control.RemoteSourceWeb, Actor: "admin", Account: "acc", Job: jobID, Idempotency: "test-key",
		Confirmed: true, Entry: control.RemoteEntry{Side: "long", Cost: 50}, Params: map[string]float64{"period": 6},
		DisableHours: 1,
	}
	return service, job, manager, command
}

func TestRemoteOpsIdempotencyRateLimitAndReadOnly(t *testing.T) {
	for _, action := range []string{control.RemoteActionForceEnter, control.RemoteActionSetJobParams, control.RemoteActionSetJobEnabled, control.RemoteActionSetEntryPause} {
		t.Run(action, func(t *testing.T) {
			service, job, manager, command := remoteOpsFixture(t)
			command.Action = action
			var callbacks atomic.Int32
			job.Strat.OnPostApi = func(client *strat.ApiCaller, msg map[string]any, jobs map[string]map[string]*strat.StratJob) error {
				callbacks.Add(1)
				if client.User != "admin" || jobs["acc"][command.Job.Pair+"_"+command.Job.TF] != job ||
					msg["action"] != control.RemoteActionSetJobParams || msg["params"].(map[string]float64)["period"] != 6 {
					return errors.New("incorrect callback scope")
				}
				msg["applied"] = true
				return nil
			}
			const n = 12
			var group sync.WaitGroup
			var executed atomic.Int32
			for range n {
				group.Go(func() {
					res, err := service.Run(command)
					if err == nil && !res.Idempotent {
						executed.Add(1)
					} else if err != nil && !strings.Contains(err.Short(), "already in progress") {
						t.Errorf("unexpected concurrent response: %v", err)
					}
				})
			}
			group.Wait()
			if executed.Load() != 1 {
				t.Fatalf("executed %d times", executed.Load())
			}
			if res, err := service.Run(command); err != nil || !res.Idempotent {
				t.Fatalf("expected replay: %+v %v", res, err)
			}
			changed := command
			changed.Confirmed = false
			if _, err := service.Run(changed); err == nil || !strings.Contains(err.Short(), "different payload") {
				t.Fatalf("expected payload conflict: %v", err)
			}
			rateLimited := command
			rateLimited.Idempotency = "other"
			if _, err := service.Run(rateLimited); err == nil || !strings.Contains(err.Short(), "rate limited") {
				t.Fatalf("expected rate limit: %v", err)
			}
			for account, want := range map[string]string{"no-trade": "no trade permission", "read-only": "no order manager"} {
				rejected := command
				rejected.Account, rejected.Actor = account, account
				if _, err := service.Run(rejected); err == nil || !strings.Contains(err.Short(), want) {
					t.Errorf("%s rejection: %v", account, err)
				}
			}
			switch action {
			case control.RemoteActionForceEnter:
				if manager.entries.Load() != 1 {
					t.Fatalf("dispatched %d requests", manager.entries.Load())
				}
			case control.RemoteActionSetJobParams:
				if values := service.JobControls("acc")[0].Params; len(values) != 1 || values[0].Value != 6 || callbacks.Load() != 1 {
					t.Fatalf("params = %+v, callbacks = %d", values, callbacks.Load())
				}
			case control.RemoteActionSetJobEnabled:
				if job.Orders().CanOpen(false) || service.JobControls("acc")[0].Enabled {
					t.Fatal("task still accepts new entries")
				}
				command.Enable, command.Actor = true, "another admin"
				if _, err := service.Run(command); err != nil || !job.Orders().CanOpen(false) || job.Orders().CanOpen(true) {
					t.Fatalf("task did not regain its original direction limits: %v", err)
				}
			case control.RemoteActionSetEntryPause:
				if until := service.EntryPauseUntil("acc"); until != 3723000 {
					t.Fatalf("incorrect entry pause deadline: %d", until)
				}
			}
		})
	}
}

func TestRemoteOpsForceEnterUnknownDispatchResultIsNotResubmitted(t *testing.T) {
	service, _, manager, command := remoteOpsFixture(t)
	command.Action = control.RemoteActionForceEnter
	manager.fail = true
	first, firstErr := service.Run(command)
	next, nextErr := service.Run(command)
	if firstErr == nil || nextErr == nil || first == nil || !first.Submitted || next == nil || !next.Idempotent || manager.entries.Load() != 1 {
		t.Fatalf("dispatch replay: first=%+v %v next=%+v %v entries=%d", first, firstErr, next, nextErr, manager.entries.Load())
	}
}

func TestRemoteOpsParameterValidationAndDurableAudit(t *testing.T) {
	service, job, _, command := remoteOpsFixture(t)
	command.Action = control.RemoteActionSetJobParams
	job.Strat.OnPostApi = func(*strat.ApiCaller, map[string]any, map[string]map[string]*strat.StratJob) error { return nil }
	for actor, value := range map[string]float64{"fraction": 5.5, "out-of-range": 21, "unacknowledged": 9} {
		command.Actor = actor
		command.Params = map[string]float64{"period": value}
		if _, err := service.Run(command); err == nil {
			t.Errorf("unexpected success for %s", actor)
		}
	}
	if value := service.JobControls("acc")[0].Params[0].Value; value != 5 {
		t.Fatalf("rejected update changed displayed parameter: %v", value)
	}
	service.Deps.Core.Stop()
	deps := &biz.RuntimeDeps{Env: &rtenv.Env{}}
	*deps = *service.Deps
	deps.Core = &core.State{}
	t.Cleanup(deps.Core.Stop)
	reopened := control.NewRemoteCommandService(deps)
	records, err := reopened.RemoteAudit(control.RemoteAuditFilter{Account: "acc", Action: command.Action, Source: "web", Actor: "FRACTION"})
	if err != nil || len(records) != 1 || records[0].Status != "error" || records[0].Job == nil ||
		*records[0].Job != command.Job || len(records[0].Params) != 1 || records[0].Params[0] != "period" {
		t.Fatalf("audit records = %+v, error = %v", records, err)
	}
	records, err = reopened.RemoteAudit(control.RemoteAuditFilter{Account: "read-only"})
	if err != nil || len(records) != 0 {
		t.Fatalf("audit escaped the account: %+v %v", records, err)
	}
}

// The dashboard's manual entry names the task by pair, without an instrument id.
func TestRemoteOpsForceEnterFindsTheTaskByPair(t *testing.T) {
	service, job, manager, command := remoteOpsFixture(t)
	symbols := ormCatalog.NewCatalogForVenue("fixture")
	if err := symbols.SetInstruments([]*orm.Instrument{job.Ins}); err != nil {
		t.Fatal(err)
	}
	service.Deps.Symbols = symbols
	command.Action, command.Job.Sid = control.RemoteActionForceEnter, 0
	if _, err := service.Run(command); err != nil || manager.entries.Load() != 1 {
		t.Fatalf("entries = %d, err = %v", manager.entries.Load(), err)
	}
	// a task paused by pair name is listed as paused and resumable
	command.Action, command.Idempotency, command.Enable = control.RemoteActionSetJobEnabled, "pause", false
	if _, err := service.Run(command); err != nil {
		t.Fatal(err)
	}
	if got := service.JobControls("acc"); len(got) != 1 || got[0].Enabled || !got[0].CanToggle {
		t.Fatalf("controls after pause = %+v", got)
	}
}
