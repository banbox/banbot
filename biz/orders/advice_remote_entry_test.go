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
