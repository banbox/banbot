package trader

import (
	"testing"

	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/series"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"

	ta "github.com/banbox/banta"
)

func TestFeedSeriesRoutesNonKlineDataSubs(t *testing.T) {
	oldAccounts := testAccounts
	testAccounts = map[string]*config.AccountConfig{
		config.DefAcc: {},
	}
	t.Cleanup(func() {
		testAccounts = oldAccounts
	})
	trader, deps := explicitTraderForTest(t)

	var got []*strat.DataFields
	var gotWarmups []bool
	job := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnData: func(s *strat.StratJob, data *strat.DataEvent) {
					got = append(got, data.DataFields)
					gotWarmups = append(gotWarmups, data.IsWarmUp)
					if data.Source != "macro" {
						t.Fatalf("unexpected source: %s", data.Source)
					}
				},
			},
		},
		DataHub: strat.NewDataHub(),
		Ins:     &orm.Instrument{ID: 11, Scope: "macro", Symbol: "CPI_US"},
		Account: config.DefAcc,
	}
	key := series.DataSubKey("macro", 11, "1d")
	// A SID-only series is resolved through the runtime's own symbol catalog.
	if err := deps.Symbols.CacheChecked(&orm.Instrument{ID: 11, Symbol: "CPI_US"}); err != nil {
		t.Fatal(err)
	}
	deps.Strategies.SetInfoJobMap(config.DefAcc, key, job)

	events := []*orm.DataSeries{
		{
			Source:    "macro",
			Sid:       11,
			TimeMS:    100,
			EndMS:     200,
			TimeFrame: "1d",
			Closed:    true,
			IsWarmUp:  true,
			Values: map[string]any{
				"value": 10.0,
			},
		},
		{
			Source:    "macro",
			Sid:       11,
			TimeMS:    200,
			EndMS:     300,
			TimeFrame: "1d",
			Closed:    true,
			Values: map[string]any{
				"value": 11.0,
			},
		},
		{
			Source:    "macro",
			Sid:       11,
			TimeMS:    300,
			EndMS:     400,
			TimeFrame: "1d",
			Closed:    true,
			Values: map[string]any{
				"value": 12.0,
			},
		},
	}
	for idx, evt := range events {
		if err := trader.FeedDataSeries(evt); err != nil {
			t.Fatalf("FeedSeries returned error for source=%s sid=%d tf=%s: %v", evt.Source, evt.Sid, evt.TimeFrame, err)
		}
		if idx == 0 && !job.IsWarmUp() {
			t.Fatalf("expected first warmup event to mark job warmup")
		}
	}
	if len(got) != len(events) {
		t.Fatalf("expected OnData called %d times, got %d", len(events), len(got))
	}
	if !gotWarmups[0] {
		t.Fatalf("expected warmup event to reach OnData, got %+v", got[0])
	}
	if job.IsWarmUp() {
		t.Fatalf("expected latest non-warmup event to clear job warmup state")
	}
	latest := job.DataHub.Get("1d", "macro", 11)
	if latest == nil || latest.TimeMS != 300 || latest.IsWarmUp {
		t.Fatalf("expected DataHub latest non-kline event at 300, got %+v", latest)
	}
	series := latest.Series("value")
	if series == nil || series.Len() != 3 || series.Get(0) != 12 || series.Get(2) != 10 {
		t.Fatalf("expected ordered non-kline value series, got %+v", series)
	}
}

func TestFeedSeriesDeliversInfoKlineToOnData(t *testing.T) {
	oldAccounts := testAccounts
	testAccounts = map[string]*config.AccountConfig{
		config.DefAcc: {},
	}
	t.Cleanup(func() {
		testAccounts = oldAccounts
	})
	trader, deps := explicitTraderForTest(t)

	exs := &orm.Instrument{ID: 11, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	env, err := ta.NewBarEnv("binance", "spot", exs.Symbol, "5m")
	if err != nil {
		t.Fatalf("NewBarEnv failed: %v", err)
	}
	deps.Strategies.SetEnv(strat.Key(exs, "5m"), env)
	if err := deps.Symbols.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}

	called := 0
	job := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{OnData: func(s *strat.StratJob, ev *strat.DataEvent) {
				called++
				if ev.Role != strat.DataRoleInfo || ev.Env != env || ev.Symbol.Symbol != exs.Symbol || ev.TimeFrame != "5m" {
					t.Fatalf("unexpected info event: %v %v %s", ev.Role, ev.Symbol, ev.TimeFrame)
				}
			}},
		},
		DataHub: strat.NewDataHub(),
		Ins:     &orm.Instrument{ID: 99, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Account: config.DefAcc,
	}
	key := series.DataSubKey("kline", exs.ID, "5m")
	deps.Strategies.SetInfoJobMap(config.DefAcc, key, job)

	evt := orm.NewDataSeriesFromKline(exs, "5m", &banexg.Kline{
		Time:      100,
		Open:      1,
		High:      2,
		Low:       0.5,
		Close:     1.5,
		Volume:    10,
		Quote:     15,
		BuyVolume: 6,
		TradeNum:  7,
	}, nil, false, true)
	if evt == nil {
		t.Fatalf("expected kline series event")
	}

	if err := trader.FeedDataSeries(evt); err != nil {
		t.Fatalf("FeedSeries returned error: %v", err)
	}
	if called != 1 {
		t.Fatalf("expected OnData(info) called once, got %d", called)
	}
}

func TestFeedSeriesCoexistsForThirdPartyAndLegacyInfoSubs(t *testing.T) {
	oldAccounts := testAccounts
	testAccounts = map[string]*config.AccountConfig{
		config.DefAcc: {},
	}
	t.Cleanup(func() {
		testAccounts = oldAccounts
	})
	trader, deps := explicitTraderForTest(t)

	macroEvents := 0
	macroJob := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnData: func(s *strat.StratJob, data *strat.DataEvent) {
					macroEvents++
					if data.Source != "macro" || data.Sid != 12 || data.TimeFrame != "1d" {
						t.Fatalf("unexpected macro routing identity: %+v", data)
					}
				},
			},
		},
		DataHub: strat.NewDataHub(),
		Ins:     &orm.Instrument{ID: 12, Scope: "macro", Symbol: "CPI_US"},
		Account: config.DefAcc,
	}
	deps.Strategies.SetInfoJobMap(config.DefAcc, series.DataSubKey("macro", 12, "1d"), macroJob)
	// A SID-only series is resolved through the runtime's own symbol catalog.
	if err := deps.Symbols.CacheChecked(&orm.Instrument{ID: 12, Symbol: "CPI_US"}); err != nil {
		t.Fatal(err)
	}

	exs := &orm.Instrument{ID: 11, Scope: "binance", Kind: orm.KindSpot, Symbol: "ETH/USDT", Base: "ETH", Quote: "USDT"}
	env, err := ta.NewBarEnv("binance", "spot", exs.Symbol, "5m")
	if err != nil {
		t.Fatalf("NewBarEnv failed: %v", err)
	}
	deps.Strategies.SetEnv(strat.Key(exs, "5m"), env)
	if err := deps.Symbols.CacheChecked(exs); err != nil {
		t.Fatal(err)
	}

	legacyCalls := 0
	legacyJob := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{OnData: func(s *strat.StratJob, ev *strat.DataEvent) {
				legacyCalls++
				if ev.Role != strat.DataRoleInfo || ev.Symbol.Symbol != exs.Symbol || ev.TimeFrame != "5m" {
					t.Fatalf("unexpected info event: %v %v %s", ev.Role, ev.Symbol, ev.TimeFrame)
				}
			}},
		},
		DataHub: strat.NewDataHub(),
		Ins:     &orm.Instrument{ID: 99, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Account: config.DefAcc,
	}
	infoCalls := 0
	modernJob := &strat.StratJob{
		Strat: &strat.TradeStrat{
			Handlers: strat.Handlers{
				OnData: func(_ *strat.StratJob, data *strat.DataEvent) {
					infoCalls++
					if data.Role != strat.DataRoleInfo || !data.IsKline() || data.IsMain() {
						t.Fatalf("unexpected info data role: %v", data.Role)
					}
					if data.Symbol == nil || data.Symbol.ID != exs.ID {
						t.Fatalf("unexpected info data symbol: %+v", data.Symbol)
					}
				},
			},
		},
		DataHub: strat.NewDataHub(),
		Ins:     &orm.Instrument{ID: 98, Symbol: "BTC/USDT", Base: "BTC", Quote: "USDT"},
		Account: config.DefAcc,
	}
	deps.Strategies.SetInfoJobMap(config.DefAcc, series.DataSubKey("kline", exs.ID, "5m"), legacyJob, modernJob)

	macroEvt := &orm.DataSeries{
		Source:    "macro",
		Sid:       12,
		TimeMS:    100,
		EndMS:     200,
		TimeFrame: "1d",
		Closed:    true,
		Values: map[string]any{
			"value": 10.0,
		},
	}
	if err := trader.FeedDataSeries(macroEvt); err != nil {
		t.Fatalf("FeedSeries returned error for macro event: %v", err)
	}
	legacyEvt := orm.NewDataSeriesFromKline(exs, "5m", &banexg.Kline{
		Time:      200,
		Open:      1,
		High:      2,
		Low:       0.5,
		Close:     1.5,
		Volume:    10,
		Quote:     15,
		BuyVolume: 6,
		TradeNum:  7,
	}, nil, false, true)
	if legacyEvt == nil {
		t.Fatalf("expected kline series event")
	}
	if err := trader.FeedDataSeries(legacyEvt); err != nil {
		t.Fatalf("FeedSeries returned error for legacy kline event: %v", err)
	}

	if macroEvents != 1 {
		t.Fatalf("expected macro OnData once, got %d", macroEvents)
	}
	if legacyCalls != 1 {
		t.Fatalf("expected first info OnData once, got %d", legacyCalls)
	}
	if infoCalls != 1 {
		t.Fatalf("expected modern info OnData once, got %d", infoCalls)
	}
	macroLatest := macroJob.DataHub.Get("1d", "macro", 12)
	if macroLatest == nil || macroLatest.TimeMS != 100 {
		t.Fatalf("expected macro DataHub latest at 100, got %+v", macroLatest)
	}
	legacyLatest := legacyJob.DataHub.Get("5m", "kline", exs.ID)
	if legacyLatest == nil || legacyLatest.TimeMS != 200 {
		t.Fatalf("expected legacy DataHub latest at 200, got %+v", legacyLatest)
	}
	if macroJob.DataHub.Get("5m", "kline", exs.ID) != nil {
		t.Fatalf("expected macro job hub to stay isolated from legacy kline key")
	}
	if legacyJob.DataHub.Get("1d", "macro", 11) != nil {
		t.Fatalf("expected legacy job hub to stay isolated from macro key")
	}
}
