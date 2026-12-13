package engine

import (
	"slices"
	"testing"

	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/rtenv"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	ta "github.com/banbox/banta"
)

func TestPickTimeFrameUsesExactScoreAndNameTieBreak(t *testing.T) {
	strategy := stratWith(&strat.TradeStrat{
		Policy: &config.RunPolicyConfig{},
		Spec: strat.Spec{
			MinTfScore: -1,
		},
	}, &config.Config{RunTimeframes: []string{"1m", "3m", "5m"}}, nil, nil, nil)
	scores := map[string]float64{"5m": 0.1008, "3m": 0.1004, "1m": 0.1004}

	for range 32 {
		var gotOrder []string
		strategy.PickTimeFrame = func(_ string, items []*core.TfScore) string {
			for _, item := range items {
				gotOrder = append(gotOrder, item.TF)
			}
			return items[0].TF
		}
		if got := strategy.ChooseTimeFrame("BTC/USDT", scores); got != "1m" {
			t.Fatalf("picked %s, want 1m from exact score/name order %v", got, gotOrder)
		}
		if !slices.Equal(gotOrder, []string{"1m", "3m", "5m"}) {
			t.Fatalf("timeframe order = %v", gotOrder)
		}
	}
}

func TestResetJobsUsesCanonicalOpenOrderView(t *testing.T) {
	cfg := &config.Config{BTStrict: true, Accounts: map[string]*config.AccountConfig{"default": {}}}
	state, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(state.Close)
	state.SetMode(core.ModeBacktest)
	strategies := NewStateWithEnv(&rtenv.Env{Core: state, Config: config.WrapSpec(cfg, "")})
	strategies.BindRuntimeAccounts(rtenv.NewAccountBook(cfg.Accounts))
	orders := ormo.NewOrderState()
	openOrders, lock := orders.GetOpenODs("default")
	lock.Lock()
	for id := int64(6); id >= 1; id-- {
		openOrders[id] = &ormo.InOutOrder{IOrder: &ormo.IOrder{
			ID: id, Sid: 1, Symbol: "BTC/USDT", Timeframe: "1m", Strategy: "rotation",
			EnterAt: ((id + 1) / 2) * 100, Short: id%2 == 1, Status: ormo.InOutStatusFullEnter,
		}}
	}
	lock.Unlock()

	btc := &orm.Instrument{ID: 1, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"}
	job := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Spec: strat.Spec{
				Name:            "rotation",
				OrderOnRotation: "open",
			},
		},
		Env: &ta.BarEnv{}, Ins: btc, TimeFrame: "1m",
	}
	Of(job).SetOrderCounts(6, 0)
	strategies.SetJobMap("default", strat.Key(btc, "1m"), map[string]*strat.StratJob{"rotation": job})
	strategies.resetJobs(state, orders)

	longIDs := make([]int64, len(Of(job).ExecutionSnapshot().LongOrders))
	for i, od := range Of(job).ExecutionSnapshot().LongOrders {
		longIDs[i] = od.ID
	}
	shortIDs := make([]int64, len(Of(job).ExecutionSnapshot().ShortOrders))
	for i, od := range Of(job).ExecutionSnapshot().ShortOrders {
		shortIDs[i] = od.ID
	}
	if !slices.Equal(longIDs, []int64{2, 4, 6}) || !slices.Equal(shortIDs, []int64{1, 3, 5}) {
		t.Fatalf("rotation order views long=%v short=%v", longIDs, shortIDs)
	}
}
