package orders

import (
	"testing"

	"github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
)

type refusingAdvice struct{ asked int }

func (r *refusingAdvice) GateEntry(engine.AdviceAsk, *strat.EnterReq) strat.AdviceGate {
	r.asked++
	return strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceStale}
}

func (r *refusingAdvice) View(engine.AdviceSubject) (strat.AdviceView, bool) {
	return strat.AdviceView{}, true
}

// An entry a person sends through the remote commands is queued although the advice allows nothing new; the strategy
// cannot get the same by using the same tag.
func TestRemoteEntryIgnoresAdvice(t *testing.T) {
	service, job, manager, command := remoteOpsFixture(t)
	port := &refusingAdvice{}
	state := engine.Of(job).Eng().Host().(*engine.State)
	state.Core = core.NewStateWith(core.WithMode(core.ModeBacktest))
	state.Config = config.NewSpec(&config.Config{AIAdvice: &config.AIAdviceConfig{Mode: config.AdviceReplay}})
	if err := state.BindAdvice(config.AdviceReplay, port); err != nil {
		t.Fatal(err)
	}
	command.Action = control.RemoteActionForceEnter
	if _, err := service.Run(command); err != nil {
		t.Fatal(err)
	}
	if port.asked != 0 || manager.entries.Load() != 1 {
		t.Fatalf("asked %d, the order manager got %d", port.asked, manager.entries.Load())
	}
	if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: core.EnterTagUserOpen, LegalCost: 50}); err != nil {
		t.Fatal(err)
	}
	if port.asked != 1 || engine.Of(job).PendingEntryCount() != 0 {
		t.Fatalf("asked %d, queued %d", port.asked, engine.Of(job).PendingEntryCount())
	}
}

// An entry of a signal script is automated, whoever activated the script: in paper mode the advice decides on it, while
// the entry an administrator sends through the same service is not asked about. Without advice both are placed.
func TestScriptEntryPassesTheAdviceGate(t *testing.T) {
	fixture := func(cfg *config.AIAdviceConfig) (*control.RemoteCommandService, *engine.State, *remoteTestManager, control.RemoteCommand, control.RemoteCommand) {
		service, job, manager, admin := remoteOpsFixture(t)
		state := engine.Of(job).Eng().Host().(*engine.State)
		state.Core = core.NewStateWith(core.WithMode(core.ModeLive), core.WithEnv(core.EnvDryRun))
		service.Deps.Core = state.Core
		state.Config = config.NewSpec(&config.Config{AIAdvice: cfg})
		admin.Action = control.RemoteActionForceEnter
		return service, state, manager, admin, control.RemoteCommand{
			Source: control.RemoteSourceScript, Actor: "script:t", Account: "acc", Action: control.RemoteActionScriptEnter,
			Confirmed: true, Idempotency: "script/t/h/1/0/" + job.Ins.Symbol,
			Script: &control.RemoteScript{ID: "t", Hash: "h", Carrier: job.Strat.Name, MaxCost: 100, Symbol: job.Ins.Symbol, Side: "long", Cost: 50},
		}
	}

	service, state, manager, admin, script := fixture(&config.AIAdviceConfig{Mode: config.AdvicePaper})
	port := &refusingAdvice{}
	if err := state.BindAdvice(config.AdvicePaper, port); err != nil {
		t.Fatal(err)
	}
	res, err := service.Run(script)
	if err == nil || res == nil || res.Rejected != strat.RejectAdviceStale || res.Submitted {
		t.Fatalf("the script entry got %+v, %v", res, err)
	}
	if port.asked != 1 || manager.entries.Load() != 0 {
		t.Fatalf("asked %d, the order manager got %d", port.asked, manager.entries.Load())
	}
	if res, err = service.Run(admin); err != nil || !res.Submitted || port.asked != 1 || manager.entries.Load() != 1 {
		t.Fatalf("the entry of a person: %+v, %v, asked %d, the order manager got %d", res, err, port.asked, manager.entries.Load())
	}

	// an entry the advice shrinks is still submitted
	service, state, manager, _, script = fixture(&config.AIAdviceConfig{Mode: config.AdvicePaper})
	if err := state.BindAdvice(config.AdvicePaper, &halvingAdvice{}); err != nil {
		t.Fatal(err)
	}
	if res, err = service.Run(script); err != nil || !res.Submitted || manager.entries.Load() != 1 {
		t.Fatalf("a shrunk script entry: %+v, %v, the order manager got %d", res, err, manager.entries.Load())
	}

	// configured but nothing bound: still refused
	service, _, manager, _, script = fixture(&config.AIAdviceConfig{Mode: config.AdvicePaper})
	if res, err = service.Run(script); err == nil || res == nil || res.Rejected != strat.RejectAdviceStale || manager.entries.Load() != 0 {
		t.Fatalf("without a bound port: %+v, %v, the order manager got %d", res, err, manager.entries.Load())
	}

	for _, cfg := range []*config.AIAdviceConfig{nil, {Mode: config.AdviceOff}} {
		service, _, manager, _, script = fixture(cfg)
		if res, err = service.Run(script); err != nil || !res.Submitted || manager.entries.Load() != 1 {
			t.Fatalf("advice off (%v): %+v, %v, the order manager got %d", cfg, res, err, manager.entries.Load())
		}
	}
}

type halvingAdvice struct{ refusingAdvice }

func (*halvingAdvice) GateEntry(engine.AdviceAsk, *strat.EnterReq) strat.AdviceGate {
	return strat.AdviceGate{Act: strat.AdviceScale, Ratio: 0.5, RecordID: "r"}
}

type namingAdvice struct{ refusingAdvice }

func (*namingAdvice) GateEntry(engine.AdviceAsk, *strat.EnterReq) strat.AdviceGate {
	return strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1, RecordID: "r", EntryID: "entry-1"}
}

// The name the advice port gives an entry is no part of the hash its command is recognised by.
func TestAdviceEntryIDLeavesTheCommandHash(t *testing.T) {
	_, job, _, _ := remoteOpsFixture(t)
	state := engine.Of(job).Eng().Host().(*engine.State)
	state.Core = core.NewStateWith(core.WithMode(core.ModeBacktest))
	hash := func() (string, string) {
		if err := engine.Of(job).SubmitEnter(&strat.EnterReq{CommandID: "c", Tag: "t", LegalCost: 50}); err != nil {
			t.Fatal(err)
		}
		reqs := engine.Of(job).Eng().DropEntryRequests()
		if len(reqs) != 1 {
			t.Fatalf("%d entries queued", len(reqs))
		}
		body, err := commandBody(struct{ Request strat.EnterReq }{*reqs[0]})
		if err != nil {
			t.Fatal(err)
		}
		return body, reqs[0].AdviceEntryID()
	}
	off, unnamed := hash()
	state.Config = config.NewSpec(&config.Config{AIAdvice: &config.AIAdviceConfig{Mode: config.AdviceReplay}})
	if err := state.BindAdvice(config.AdviceReplay, &namingAdvice{}); err != nil {
		t.Fatal(err)
	}
	on, named := hash()
	if unnamed != "" || named != "entry-1" || on != off {
		t.Fatalf("entry %q then %q\noff %s\non  %s", unnamed, named, off, on)
	}
}
