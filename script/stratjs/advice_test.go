package stratjs

import (
	"context"
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/script"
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

// A script is a strategy: the advice gate decides on its entries, whatever tag they carry.
func TestScriptEntriesAskForAdvice(t *testing.T) {
	src := &fakeScriptSource{}
	env := &scriptTestEnv{t: t, state: engine.NewState()}
	SetSource(env.state, src)
	src.cur.Store(fakeVersion("r", 0, map[string]bool{"onData": true}, func(script.CallInput) (*script.Result, error) {
		return &script.Result{}, nil
	}))
	ts, bad := env.state.NewStrategyChecked(&config.RunPolicyConfig{Name: "js:fake"})
	if bad != nil {
		t.Fatal(bad)
	}
	job := newScriptJob(t, ts, "BTC/USDT")
	cs := core.NewStateWith(core.WithMode(core.ModeBacktest))
	env.state.Core = cs
	engine.Of(job).BindRuntimeState(env.state, cs, nil)
	feedBar(t, job, 1)
	port := &refusingAdvice{}
	env.state.Config = config.NewSpec(&config.Config{AIAdvice: &config.AIAdviceConfig{Mode: config.AdviceReplay}})
	if err := env.state.BindAdvice(config.AdviceReplay, port); err != nil {
		t.Fatal(err)
	}
	h := &scriptStrat{state: env.state, name: "fake"}
	sink := &scriptIntentSink{h: h, job: job, hash: "r", evKey: rawKey("e")}
	for i, tag := range []string{"x", core.EnterTagUserOpen} {
		in := script.Intent{Action: "enter", Tag: tag, Args: map[string]any{"legalCost": 100.0}}
		if err := sink.Submit(context.Background(), "fake", "r", in); err != nil {
			t.Fatal(err)
		}
		if port.asked != i+1 || engine.Of(job).PendingEntryCount() != 0 {
			t.Fatalf("tag %s: asked %d, queued %d", tag, port.asked, engine.Of(job).PendingEntryCount())
		}
	}
}
