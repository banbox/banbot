package trader

import (
	"testing"

	accountpkg "github.com/banbox/banbot/biz/account"
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banbot/strat/engine"
	"github.com/banbox/banexg/errs"
	ta "github.com/banbox/banta"
)

type expiryPort struct{}

func (expiryPort) GateEntry(engine.AdviceAsk, *strat.EnterReq) strat.AdviceGate {
	return strat.AdviceGate{Act: strat.AdvicePass, Ratio: 1}
}
func (expiryPort) View(engine.AdviceSubject) (strat.AdviceView, bool) {
	return strat.AdviceView{}, false
}
func (expiryPort) AskProposal(engine.ProposalQuestion) (string, string) {
	return "t1", ""
}
func (expiryPort) TakeProposal(string) (strat.ProposalAnswer, bool) {
	return strat.ProposalAnswer{Side: "long", Ratio: 1, Stop: 1960}, true
}
func (p expiryPort) ResolveProposal(string, float64) strat.ProposalAnswer {
	answer, _ := p.TakeProposal("")
	return answer
}

type noOrders struct{ accountpkg.IOrderMgr }

func (noOrders) ProcessOrders(*strat.StratJob) ([]*ormo.InOutOrder, []*ormo.InOutOrder, *errs.Error) {
	return nil, nil, nil
}

// A waiting AI proposal whose bar arrived too late to be traded is handed over as bar_expired.
func TestExpiredBarExpiresTheProposal(t *testing.T) {
	for _, expired := range []bool{false, true} {
		cfg := &config.Config{AIAdvice: &config.AIAdviceConfig{Mode: config.AdviceReplay, Propose: config.AIAdvicePropose{Enabled: true}}}
		coreState, err := core.NewState(nil)
		if err != nil {
			t.Fatal(err)
		}
		coreState.SetMode(core.ModeBacktest)
		clock := btime.NewClockState(true, nil)
		state := engine.NewStateWithEnv(&rtenv.Env{Core: coreState, Clock: clock, Config: config.NewSpec(cfg)})
		if err := state.BindAdvice(config.AdviceReplay, expiryPort{}); err != nil {
			t.Fatal(err)
		}
		env, envErr := ta.NewBarEnv("binance", "linear", "BTC/USDT:USDT", "1h")
		if envErr != nil {
			t.Fatal(envErr)
		}
		var reasons []string
		ask := false
		job := strat.NewJob(&strat.TradeStrat{Spec: strat.Spec{Name: "p"}, Handlers: strat.Handlers{
			OnBar: func(s *strat.StratJob) {
				if ask {
					if ok, reason := s.Propose(strat.ProposeSpec{Tag: "ai", MinStopDist: 0.01, MaxStopDist: 0.05}); !ok {
						t.Fatal(reason)
					}
				}
			},
			OnProposal: func(_ *strat.StratJob, p *strat.Proposal) { reasons = append(reasons, p.Reason()) },
		}}, env, &orm.Instrument{ID: 1, Symbol: "BTC/USDT:USDT"}, "1h", config.DefAcc)
		engine.Of(job).Eng().SetRuntime(strat.Runtime{Host: state, Core: coreState, Clock: clock, Prices: marketstate.NewPriceState()})

		trader, at := &Trader{}, int64(1_700_000_000_000)
		bar := func(barExpired bool) {
			t.Helper()
			if err := env.OnBar(at, 2000, 2002, 1998, 2000, 1000, 2e6, 500, 10); err != nil {
				t.Fatal(err)
			}
			evt := &orm.DataSeries{Sid: 1, TimeFrame: "1h", TimeMS: at, EndMS: at + 3600_000, Closed: true}
			at += 3600_000
			if err := trader.onAccountDataSeriesJob(noOrders{}, job, evt, nil, barExpired); err != nil {
				t.Fatal(err)
			}
		}
		for range strat.ProposalBars {
			bar(false)
		}
		ask = true
		bar(false)
		ask = false
		bar(expired)
		want := ""
		if expired {
			want = strat.ProposalBarExpired
		}
		if len(reasons) != 1 || reasons[0] != want {
			t.Fatalf("expired %v: %q", expired, reasons)
		}
	}
}
