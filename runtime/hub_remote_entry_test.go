package runtime

import (
	"strings"
	"testing"
	"time"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	ta "github.com/banbox/banta"
)

// A manual entry from the dashboard is queued on the job and processed by the order manager, which drops what it
// cannot place without returning an error. The command must answer with that refusal, not "submitted".
func TestHubRemoteEntryReportsTheRefusal(t *testing.T) {
	f := newHubMinimumFixture(t, 10) // minimum order: 10 steps of 0.1 unit
	env, err := ta.NewBarEnv("fixture", "linear", "BTC", "1m")
	if err != nil {
		t.Fatal(err)
	}
	if err = env.OnBar(60000, 100, 100, 100, 100, 1, 100, 1, 1); err != nil {
		t.Fatal(err)
	}
	account := f.rt.BizDeps().DefaultAccount
	job := &strat.StratJob{Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "legacy"}}, Env: env, Ins: endSymbol, TimeFrame: "1m", Account: account}
	engine.Of(job).BindRuntimeState(f.rt.Strategies, f.rt.Core, f.rt.Clock)
	engine.Of(job).BindRuntimeMarket(f.rt.Market.Prices, f.rt.Clock)
	engine.Of(job).SetOpenLimits(0, 0)
	f.rt.Strategies.SetJobMap(account, strat.Key(job.Ins, "1m"), map[string]*strat.StratJob{"legacy": job})
	deps := f.rt.BizDeps()
	deps.Config = config.NewSpecWithDirs(&config.Config{Name: "remote-entry"}, t.TempDir(), "")
	service := control.NewRemoteCommandService(deps)
	command := control.RemoteCommand{Source: control.RemoteSourceWeb, Actor: "admin", Account: account, Confirmed: true,
		Action: control.RemoteActionForceEnter, Job: control.RemoteJobID{Pair: "BTC", Sid: 1, TF: "1m", Strategy: "legacy"},
		Entry: control.RemoteEntry{Side: "long", Cost: 1}}

	res, runErr := service.Run(command)
	if runErr == nil || !strings.Contains(runErr.Short(), "size_rejected") || res == nil || res.Submitted || res.Rejected != "size_rejected" {
		t.Fatalf("below-minimum entry: res=%+v err=%v", res, runErr)
	}
	records, auditErr := service.RemoteAudit(control.RemoteAuditFilter{Account: account, Action: control.RemoteActionForceEnter})
	if auditErr != nil || len(records) != 1 || records[0].Status != "error" || records[0].Submitted {
		t.Fatalf("audit of the refused entry: %+v %v", records, auditErr)
	}

	command.Entry.Cost, command.Actor = 500, "second admin"
	service.Now = stepClock()
	res, runErr = service.Run(command)
	if runErr != nil || res == nil || !res.Submitted || res.Rejected != "" {
		t.Fatalf("valid entry: res=%+v err=%v", res, runErr)
	}

	// Refused by the account owner, which answers after the request left the job queue.
	command.Entry.Cost, command.Actor = 950, "third admin"
	res, runErr = service.Run(command)
	if runErr == nil || res == nil || res.Submitted || res.Rejected != "risk_limit" {
		t.Fatalf("oversized entry: res=%+v err=%v", res, runErr)
	}
}

// stepClock moves past the per-actor rate limit on every call.
func stepClock() func() time.Time {
	at := time.Now()
	return func() time.Time { at = at.Add(time.Minute); return at }
}
