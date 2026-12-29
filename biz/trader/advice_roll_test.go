package trader

import (
	"testing"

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

// A position is carried to the new contract although the advice allows nothing new; the strategy's own entry on the
// same series is refused.
func TestContractRollIgnoresAdvice(t *testing.T) {
	env, feed, _, od := rollSetup(t, "")
	port := &refusingAdvice{}
	env.deps.Strategies.ConfigView().AIAdvice = &config.AIAdviceConfig{Mode: config.AdviceReplay}
	if err := env.deps.Strategies.BindAdvice(config.AdviceReplay, port); err != nil {
		t.Fatal(err)
	}
	feed.feedWith(scnBar{At: "2024-03-06 21:00", C: 5100}, func(e *scnEnv) {
		if err := engine.Of(rollJob(e)).SubmitEnter(&strat.EnterReq{Tag: "more", Amount: 1}); err != nil {
			t.Fatal(err)
		}
	})
	feed.feed(scnBar{At: "2024-03-06 22:00", C: 5100})
	if od.ExitTag != core.ExitTagRoll {
		t.Fatalf("old leg exit %q", od.ExitTag)
	}
	open := env.oneOpen()
	if open.Symbol != "ag2405" || open.EnterTag != "long" || open.Enter.Filled != 2 || port.asked != 1 {
		t.Fatalf("new leg %s %q %v, asked %d", open.Symbol, open.EnterTag, open.Enter.Filled, port.asked)
	}
}
