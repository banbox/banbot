package live

import (
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

type refusingAdvice struct{ asked atomic.Int32 }

func (r *refusingAdvice) GateEntry(engine.AdviceAsk, *strat.EnterReq) strat.AdviceGate {
	r.asked.Add(1)
	return strat.AdviceGate{Act: strat.AdviceBlock, Reason: strat.RejectAdviceStale}
}

func (*refusingAdvice) View(engine.AdviceSubject) (strat.AdviceView, bool) {
	return strat.AdviceView{}, true
}

type entryCounter struct {
	liveMCPOrderManager
	entries atomic.Int32
}

func (m *entryCounter) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	entries, _ := engine.Of(job).DrainOrderRequests()
	m.entries.Add(int32(len(entries)))
	return nil, nil, nil
}

// An approval rule only says what an agent may ask for. A force_enter within all its limits waits, also through the
// periodic reconciliation, until an administrator decides on that very request; so it is a person's entry, which the
// advice is not asked about.
func TestForceEnterOfAnAgentWaitsForAPerson(t *testing.T) {
	app, h := liveMCPTestApp(t, liveApprovalTestConfig())
	manager := &entryCounter{}
	seedLiveApprovalOrders(h, &manager.liveMCPOrderManager)
	h.Deps.Trading.SetOrderManager("acc", manager)
	eth := h.Deps.Symbols.BySID(7)
	env, err := ta.NewBarEnv("approval-test", "spot", eth.Symbol, "1m")
	if err != nil {
		t.Fatal(err)
	}
	if err := env.OnBar(60000, 25, 26, 24, 25, 1000, 25000, 500, 50); err != nil {
		t.Fatal(err)
	}
	state := engine.NewState()
	h.Deps.Strategies = state
	state.Core = h.Deps.Core
	state.Config = config.NewSpec(&config.Config{AIAdvice: &config.AIAdviceConfig{Mode: config.AdvicePaper}})
	port := &refusingAdvice{}
	if err := state.BindAdvice(config.AdvicePaper, port); err != nil {
		t.Fatal(err)
	}
	job := &strat.StratJob{Account: "acc", Ins: eth, TimeFrame: "1m", Env: env, Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "test-strategy"}}}
	engine.Of(job).BindRuntimeState(state, h.Deps.Core, h.Deps.Clock)
	engine.Of(job).SetOpenLimits(3, -1)
	state.SetJobMap("acc", strat.Key(eth, "1m"), map[string]*strat.StratJob{"test-strategy": job})

	session, ctx := liveMCPSession(t, app, "trader", "acc")
	_, failed, raw := callLiveMCP(t, ctx, session, "force_enter", map[string]any{"pair": "ETH/USDT", "strategy": "test-strategy", "tf": "1m",
		"side": "long", "cost": 10, "idempotency_key": "enter-1"})
	if failed {
		t.Fatal(raw)
	}
	id, _ := liveApprovalCreation(t, raw)
	h.Approvals.ReconcileAll(time.Now(), 0)
	time.Sleep(50 * time.Millisecond)
	if record := getLiveApproval(t, app, id); record["status"] != "pending" || manager.entries.Load() != 0 {
		t.Fatalf("carried out without a decision: %v, %d entries", record["status"], manager.entries.Load())
	}
	for _, by := range [][2]string{{"trader", "requester-password"}, {"approver", "wrong"}} {
		if status := approveAs(t, app, id, by[0], by[1]); status == http.StatusOK || manager.entries.Load() != 0 {
			t.Fatalf("%s: status %d, %d entries", by[0], status, manager.entries.Load())
		}
	}
	if status := approveAs(t, app, id, "approver", liveApprovalPassword); status != http.StatusOK {
		t.Fatalf("approval returned %d", status)
	}
	if record := waitLiveApproval(t, app, id); record["status"] != "succeeded" || record["approver"] != "approver" || manager.entries.Load() != 1 || port.asked.Load() != 0 {
		t.Fatalf("%v by %v (%v), %d entries, advice asked %d times", record["status"], record["approver"], record["reason"], manager.entries.Load(), port.asked.Load())
	}
	// what a strategy submits on the same task is refused
	if err := engine.Of(job).SubmitEnter(&strat.EnterReq{Tag: "t", LegalCost: 10}); err != nil || port.asked.Load() != 1 || engine.Of(job).PendingEntryCount() != 0 {
		t.Fatalf("%v, asked %d", err, port.asked.Load())
	}
}
