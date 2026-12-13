package examples

import (
	"math"
	"testing"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
)

// Every example is registered in the "examples" group and builds a strategy. The pattern examples run on the
// back-test path in biz/scenario_examples_*_test.go; this file covers the registration and the parts that need no
// trader (parameters, pushed data, derived series).
func TestExamplesAreRegisteredInTheExamplesGroup(t *testing.T) {
	for _, name := range []string{"ma_cross", "quality_stock", "multi_tf", "session_breakout", "rank_pick", "ws_flow", "derived_spread"} {
		factory, ok := strat.GetStrategyFactory("examples:" + name)
		if !ok {
			t.Fatalf("examples:%s is not registered", name)
		}
		stg := factory(&config.RunPolicyConfig{Name: "examples:" + name})
		if stg == nil || stg.OnBar == nil && stg.OnData == nil {
			t.Fatalf("%s: strategy without OnBar/OnData", name)
		}
		if err := stg.Spec.Validate(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
}

func TestMACrossParams(t *testing.T) {
	stg := MACross(&config.RunPolicyConfig{Params: map[string]float64{"fast": 3, "slow": 9}})
	if stg.WarmupNum != 11 {
		t.Fatalf("warm-up %d, want slow+2", stg.WarmupNum)
	}
	defer func() {
		if _, ok := config.AsBadParamError(recover()); !ok {
			t.Fatal("fast >= slow must be a bad parameter error")
		}
	}()
	MACross(&config.RunPolicyConfig{Name: "bad", Params: map[string]float64{"fast": 9, "slow": 3}})
}

func TestContinuousDemoSnippet(t *testing.T) {
	if st := ContinuousDemo(&config.RunPolicyConfig{}); st == nil || st.OnBar == nil || st.OnEvent == nil {
		t.Fatal("the documented continuous-futures strategy does not build")
	}
}

// requests binds a job to a fresh State and returns a function listing the requests the strategy made so far,
// as "enter:<tag>" / "exit:<tag>": the queued ones plus those the strategy API refused (seen by the observer).
func requests(t *testing.T, stg *strat.TradeStrat, tf string) (*strat.StratJob, func() []string) {
	t.Helper()
	ins := &orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT", Kind: orm.KindSpot}
	env, err := ta.NewBarEnv("fixture", "spot", ins.Symbol, tf)
	if err != nil {
		t.Fatal(err)
	}
	env.MaxCache = 256
	coreState, cerr := core.NewState(nil)
	if cerr != nil {
		t.Fatal(cerr)
	}
	cfg := &config.Config{BaseCurrency: "USDT", StakeAmount: 200, WalletAmounts: map[string]float64{"USDT": 10000},
		Accounts: map[string]*config.AccountConfig{"default": {}}}
	state := engine.NewStateWithEnv(&rtenv.Env{Core: coreState, Config: config.WrapSpec(cfg, ""), Symbols: catalog.NewCatalog()})
	var tags []string
	state.SetOrderRequestObserver(func(_ *strat.StratJob, _ int64, entry *strat.EnterReq, exit *strat.ExitReq, _ []*ormo.InOutOrder, _ string) {
		if entry != nil {
			tags = append(tags, "enter:"+entry.Tag)
		}
		if exit != nil {
			tags = append(tags, "exit:"+exit.Tag)
		}
	})
	job := &strat.StratJob{Strat: stg, Env: env, Ins: ins, TimeFrame: tf, Account: "default", DataHub: strat.NewDataHub(),
		TPMaxs: map[int64]float64{}, CloseLong: true, CloseShort: true}
	engine.Of(job).BindRuntimeState(state, coreState, nil)
	return job, func() []string {
		out := append([]string(nil), tags...)
		snap := engine.Of(job).ExecutionSnapshot()
		for _, e := range snap.Entrys {
			out = append(out, "enter:"+e.Tag)
		}
		for _, x := range snap.Exits {
			out = append(out, "exit:"+x.Tag)
		}
		return out
	}
}

// ws_flow: trades and the order book arrive in OnData as DataRoleTrades/DataRoleDepth, the bar decides.
func TestWsFlowAccumulatesPushesAndDecidesOnTheBar(t *testing.T) {
	stg := WsFlow(&config.RunPolicyConfig{})
	job, seen := requests(t, stg, "1h")
	subs := strat.CollectWsSubs(job)
	if len(subs) != 2 {
		t.Fatalf("subscriptions %+v", subs)
	}
	if k0, _ := strat.WsSubKind(subs[0]); k0 != strat.WsTrade {
		t.Fatalf("first subscription %q", k0)
	}
	if k1, _ := strat.WsSubKind(subs[1]); k1 != strat.WsDepth || subs[1].Ins != job.Ins {
		t.Fatalf("second subscription %q", k1)
	}
	engine.Of(job).OnWsTrades("BTC/USDT", []*banexg.Trade{{Side: "buy", Amount: 8}, {Side: "sell", Amount: 2}})
	book := banexg.NewQuoteBook("BTC/USDT", 100, 1, 101, 1, 1)
	engine.Of(job).OnWsDepth(book)
	st, _ := job.More.(*flowState)
	if st == nil || st.buy != 8 || st.sell != 2 || st.spread != 1 {
		t.Fatalf("accumulated flow %+v", st)
	}
	if err := job.Env.OnBar(3_600_000, 100, 101, 99, 100, 10, 0, 0, 0); err != nil {
		t.Fatal(err)
	}
	engine.Of(job).Eng().DeliverMain(nil)
	if got := seen(); len(got) != 1 || got[0] != "enter:buy_flow" {
		t.Fatalf("requests %v, want the buy_flow entry (80%% of the pushed volume was buys)", got)
	}
	if st.buy != 0 || st.sell != 0 {
		t.Fatal("the bar must consume the accumulated flow")
	}
}

// derived_spread: the expression is a derived subscription and the derived event drives the entry.
func TestDerivedSpreadSubscribesAndTrades(t *testing.T) {
	stg := DerivedSpread(&config.RunPolicyConfig{})
	job, seen := requests(t, stg, "1h")
	subs := stg.OnDataSubs(job)
	if len(subs) != 1 || subs[0].Source != orm.SeriesSourceDerived || subs[0].TimeFrame != "1h" {
		t.Fatalf("subscriptions %+v", subs)
	}
	hub := strat.NewDataHub()
	hub.Configure(subs)
	row := func(at int64, v float64) *strat.DataEvent {
		fields := hub.Set(&orm.DataSeries{Source: orm.SeriesSourceDerived, Sid: subs[0].Ins.ID, TimeFrame: "1h",
			TimeMS: at, EndMS: at + 3_600_000, Closed: true, Values: map[string]any{"value": v}})
		return &strat.DataEvent{DataFields: fields, Role: strat.DataRoleDerived, Symbol: job.Ins}
	}
	stg.OnData(job, row(0, 0.2))
	stg.OnData(job, row(3_600_000, math.NaN()))
	if got := seen(); len(got) != 0 {
		t.Fatalf("a spread inside the band or a NaN must not trade: %v", got)
	}
	stg.OnData(job, row(7_200_000, -2))
	if got := seen(); len(got) != 1 || got[0] != "enter:spread_low" {
		t.Fatalf("requests %v, want the spread_low entry", got)
	}
}
