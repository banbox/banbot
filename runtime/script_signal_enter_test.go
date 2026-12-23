package runtime

import (
	"math"
	"strings"
	"sync"
	"testing"

	acct "github.com/banbox/banbot/biz/account"
	ctl "github.com/banbox/banbot/biz/control"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/script"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

type sigEntryMgr struct {
	acct.IOrderMgr
	mu      sync.Mutex
	entries []*strat.EnterReq
}

func (m *sigEntryMgr) ProcessOrders(job *strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	entries, _ := engine.Of(job).DrainOrderRequests()
	m.mu.Lock()
	defer m.mu.Unlock()
	m.entries = append(m.entries, entries...)
	return nil, nil, nil
}

func (m *sigEntryMgr) list() []*strat.EnterReq {
	m.mu.Lock()
	defer m.mu.Unlock()
	return append([]*strat.EnterReq(nil), m.entries...)
}

// enterFixture runs one signal entry with args on a carrier job whose last price is 100.
func enterFixture(t *testing.T, args string) (*sigEnv, *sigEntryMgr) {
	t.Helper()
	e := newSigEnv(t)
	e.sig.Stop()
	mgr := &sigEntryMgr{}
	bars, err := ta.NewBarEnv("fixture", "linear", "BTC/USDT", "1h")
	if err != nil {
		t.Fatal(err)
	}
	if err = bars.OnBar(3600_000, 100, 101, 99, 100, 1000, 100000, 500, 50); err != nil {
		t.Fatal(err)
	}
	e.wire = func() {
		e.deps.Clock = btime.NewClockState(true, nil)
		e.deps.Clock.SetTimeMS(e.clock.Load())
		e.deps.Strategies = engine.NewState()
		e.deps.Trading.SetOrderManager("acc", mgr)
		job := &strat.StratJob{Strat: &strat.TradeStrat{Spec: strat.Spec{Name: "demo"}}, TimeFrame: "1h", Env: bars,
			Ins: &orm.Instrument{ID: 5, Symbol: "BTC/USDT", Kind: orm.KindPerp}, Account: "acc"}
		engine.Of(job).BindRuntimeState(e.deps.Strategies, e.deps.Core, e.deps.Clock)
		engine.Of(job).SetOpenLimits(3, 3)
		e.deps.Strategies.SetJobMap("acc", strat.Key(job.Ins, "1h"), map[string]*strat.StratJob{"demo": job})
	}
	e.start()
	t.Cleanup(func() { e.sig.Stop() })
	hash := e.put(`const meta={name:'sig',slot:'signal',capabilities:['notify','trade']};
function onBar(ctx){ if (!ctx.state.done) { ctx.state.done = true; ctx.enter(` + args + `); ctx.notify('info','ran'); } }`)
	req := activateReq(hash)
	req.Carrier, req.MaxCost, req.Capabilities = "demo", 20, []script.Capability{script.CapNotify, script.CapTrade}
	_, rerr := e.svc.Run(ctl.RemoteCommand{Source: ctl.RemoteSourceWeb, Actor: "owner", Account: "acc",
		Action: ctl.RemoteActionScriptActivate, Script: &req, Confirmed: true})
	if rerr != nil {
		t.Fatal(rerr)
	}
	return e, mgr
}

func TestScriptSignalEnterHonoursStopAndTakeProfit(t *testing.T) {
	for _, c := range []struct {
		side   string
		sl, tp float64
	}{{"long", 97, 106}, {"short", 103, 94}} {
		t.Run(c.side, func(t *testing.T) {
			e, mgr := enterFixture(t, `{side:'`+c.side+`', stopLossPct:0.03, takeProfitPct:0.06}`)
			e.waitText("ran")
			e.sig.Stop() // waits for the in-flight call, intents included
			got := mgr.list()
			if len(got) != 1 {
				t.Fatalf("entries=%d %v", len(got), e.texts())
			}
			if math.Abs(got[0].StopLoss-c.sl) > 1e-9 || math.Abs(got[0].TakeProfit-c.tp) > 1e-9 || got[0].LegalCost != 20 {
				t.Fatalf("stop=%v takeProfit=%v cost=%v, want %v %v 20", got[0].StopLoss, got[0].TakeProfit, got[0].LegalCost, c.sl, c.tp)
			}
		})
	}
}

// An entry whose stop (or other argument) cannot be honoured is not opened at all.
func TestScriptSignalEnterFailsInsteadOfOpeningUnprotected(t *testing.T) {
	for name, args := range map[string]string{
		"stop pct above 1":      `{side:'long', stopLossPct:1.5}`,
		"stop pct not a number": `{side:'long', stopLossPct:'3%'}`,
		"stop pct zero":         `{side:'long', stopLossPct:0}`,
		"stop on wrong side":    `{side:'long', stopLoss:120}`,
		"leverage":              `{side:'long', stopLossPct:0.03, leverage:5}`,
		"misspelled stop":       `{side:'long', stoploss:0.03}`,
		"both stops":            `{side:'long', stopLoss:90, stopLossPct:0.03}`,
	} {
		t.Run(name, func(t *testing.T) {
			e, mgr := enterFixture(t, args)
			e.waitText("trade intent rejected")
			if got := mgr.list(); len(got) != 0 {
				t.Fatalf("opened anyway: %+v", got[0])
			}
			for _, x := range e.texts() {
				if strings.Contains(x, "script failed") {
					t.Fatalf("a rejected intent is not a script failure: %s", x)
				}
			}
		})
	}
}
