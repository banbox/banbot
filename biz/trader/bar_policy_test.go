package trader

import (
	"sync/atomic"
	"testing"

	"github.com/banbox/banbot/biz"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

func TestPolicyForRunMode(t *testing.T) {
	deps := func(mode core.Mode, parallel bool) *biz.RuntimeDeps {
		return &biz.RuntimeDeps{Env: &rtenv.Env{Core: core.NewStateWith(core.WithMode(mode), core.WithParallelOnBar(parallel))}}
	}
	cases := []struct {
		name                      string
		deps                      *biz.RuntimeDeps
		parallel, ordered, coarse bool
		reconcile, logs           bool
	}{
		{"backtest ignores parallel_on_bar", deps(core.ModeBacktest, true), false, true, true, false, false},
		{"live serial", deps(core.ModeLive, false), false, false, false, true, true},
		{"live parallel", deps(core.ModeLive, true), true, false, false, true, true},
		{"no mode", deps(core.ModeBy(false, false), false), false, false, false, true, false},
		{"no deps", nil, false, false, false, true, false},
	}
	for _, c := range cases {
		p := policyFor(c.deps)
		if p.Parallel() != c.parallel || p.OrderedJobs() != c.ordered || p.CoarseFallback() != c.coarse ||
			p.ReconcileRolls() != c.reconcile || p.LogsBars() != c.logs {
			t.Errorf("%s: policy %T = parallel %v ordered %v coarse %v reconcile %v logs %v", c.name, p,
				p.Parallel(), p.OrderedJobs(), p.CoarseFallback(), p.ReconcileRolls(), p.LogsBars())
		}
	}
}

// Every scheduler runs all jobs of an account through the same runAccount.
func TestRunAccountSchedulers(t *testing.T) {
	for _, pol := range []BarPolicy{livePolicy{parallel: true}, livePolicy{}, backtestPolicy{}} {
		trader, deps := explicitTraderForTest(t)
		exs := &orm.Instrument{ID: 11, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
		env, err := ta.NewBarEnv("binance", "spot", exs.Symbol, "1m")
		if err != nil {
			t.Fatal(err)
		}
		var calls atomic.Int32
		jobs := map[string]*strat.StratJob{}
		for _, key := range []string{"c", "b", "a"} {
			jobs[key] = &strat.StratJob{
				Strat: &strat.TradeStrat{Handlers: strat.Handlers{OnBar: func(*strat.StratJob) { calls.Add(1) }}},
				Env:   env, DataHub: strat.NewDataHub(), Ins: exs, TimeFrame: "1m", Account: config.DefAcc,
			}
		}
		deps.Strategies.SetJobMap(config.DefAcc, strat.Key(exs, "1m"), jobs)
		evt := orm.NewDataSeriesFromKline(exs, "1m", &banexg.Kline{Time: 60_000, Close: 1}, nil, true, true)
		bar := barCtx{t: trader, pol: pol, evt: evt, env: env, exs: exs}
		run := &accountRun{key: config.DefAcc, name: config.DefAcc, mgr: trader.orderManager(config.DefAcc)}
		if err := bar.runAccount(run, nil); err != nil {
			t.Fatalf("%T: %v", pol, err)
		}
		if got := calls.Load(); got != 3 {
			t.Fatalf("%T ran %d jobs, want 3", pol, got)
		}
	}
}
