package trader

import (
	"context"
	"strings"
	"testing"

	"github.com/banbox/banbot/orm/schemas"

	"github.com/banbox/banbot/strat/engine"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	exgmarket "github.com/banbox/banbot/exg/market"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banbot/orm/download"
	ormStorage "github.com/banbox/banbot/orm/storage"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"

	utils2 "github.com/banbox/banexg/utils"

	ta "github.com/banbox/banta"
)

// initApp loads the process configuration and returns the exchange built from
// it; the exchange is owned by the caller, not by a package global.
func initApp() (banexg.Venue, *ormStorage.Storage, *errs.Error) {
	var args config.LoadOptions
	if dir, text, ok := testutil.HermeticDBConfig(); ok {
		args = config.LoadOptions{NoDefault: true, DataDir: dir, ConfigData: text}
	}
	snapshot, err := config.LoadRuntimeSpec(&args)
	if err != nil {
		return nil, nil, err
	}
	config.LogOptions{}.Install(true)
	cfg := snapshot.View()
	markets, err := exgmarket.NewMarkets(cfg, exgmarket.MarketOptions{Env: cfg.Env})
	if err != nil {
		return nil, nil, err
	}
	market, err := markets.Sole("strategy run test")
	if err != nil {
		return nil, nil, err
	}
	ctx := context.Background()
	storage, err := ormStorage.OpenStorage(ctx, cfg.Database, snapshot.DataDir())
	if err != nil {
		return nil, nil, err
	}
	if err = storage.EnsureSchema(ctx, cfg.Database, schemas.RefSteps()); err != nil {
		storage.Close()
		return nil, nil, err
	}
	return market.DataExchange(), storage, nil
}

func TestStratRun(t *testing.T) {
	testutil.RequireLive(t, testutil.ExchangeHosts...)
	// "hammer" lives in a private strategy repository; it is only present in a binary built with it
	if _, ok := strat.GetStrategyFactory("hammer"); !ok {
		t.Skip("strategy \"hammer\" is not compiled into this test binary")
	}
	exchange, storage, err := initApp()
	if err != nil {
		panic(err)
	}
	defer storage.Close()
	info := exchange.Info()
	exgName, market := info.ID, info.MarketType
	symbols := catalog.NewCatalogWithStorage(storage, nil, exgName)
	_, err = catalog.LoadMarkets(symbols, exchange, false, catalog.MarketLoad{})
	if err != nil {
		// the test loads the live exchange market list: an unreachable or geo-blocked venue is no code failure
		if err.Code == errs.CodeNetFail || strings.Contains(err.Message(), "exchange request failed") {
			t.Skipf("live exchange is not reachable from this host: %v", err)
		}
		panic(err)
	}
	prices := marketstate.NewPriceState()
	barNum := 300
	tf := "1h"
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	pairs := []string{"ETC/USDT:USDT", "AVAX/USDT:USDT", "DOT/USDT:USDT", "LTC/USDT:USDT", "ETH/USDT:USDT",
		"ARPA/USDT:USDT", "SOL/USDT:USDT", "1000XEC/USDT:USDT", "DOGE/USDT:USDT", "MANA/USDT:USDT",
		"SAND/USDT:USDT", "BLUR/USDT:USDT", "1000LUNC/USDT:USDT", "BCH/USDT:USDT", "ID/USDT:USDT",
		"SFP/USDT:USDT", "WAVES/USDT:USDT", "CHZ/USDT:USDT", "MASK/USDT:USDT", "BNB/USDT:USDT"}
	stagy := engine.NewState().NewStrategy(&config.RunPolicyConfig{Name: "hammer"})
	if stagy == nil {
		panic("load strategy fail")
	}
	accJobs := make(map[string]map[string]*strat.StratJob)
	envs := make(map[string]*ta.BarEnv)
	if err = download.EnsureCurSymbolsWithRuntimeConfig(context.Background(), symbols, exchange, pairs, nil, "", nil); err != nil {
		panic(err)
	}
	for _, symbol := range pairs {
		exs, err := symbols.Resolve(symbol)
		if err != nil {
			panic(err)
		}
		envKey := strings.Join([]string{symbol, tf}, "_")
		env, _ := ta.NewBarEnv(exgName, market, symbol, tf)
		env.MaxCache = strat.DefaultDataHubCache
		envs[envKey] = env
		job := &strat.StratJob{
			Strat:     stagy,
			Env:       env,
			Ins:       exs,
			TimeFrame: tf,
		}
		jobs, ok := accJobs[envKey]
		if !ok {
			jobs = make(map[string]*strat.StratJob)
			accJobs[envKey] = jobs
		}
		jobs[job.Strat.Name] = job
	}
	curTime := utils2.AlignTfMSecs(btime.UTCStamp(), tfMSecs) - tfMSecs*int64(barNum)
	norBar := banexg.Kline{Time: curTime, Open: 0.1, High: 0.1, Low: 0.1, Close: 0.1, Volume: 0.1}
	for i := 0; i < barNum; i++ {
		curTime += tfMSecs
		bar := &banexg.PairTFKline{
			Kline:     norBar,
			TimeFrame: tf,
		}
		bar.Time = curTime
		if i%5 == 0 {
			// 构造一个锤子
			bar.Kline = banexg.Kline{Time: curTime, Open: 0.1, High: 0.1, Low: 0.08, Close: 0.097, Volume: 0.1}
		}
		for _, pair := range pairs {
			bar.Symbol = pair
			envKey := strings.Join([]string{pair, tf}, "_")
			env, _ := envs[envKey]
			env.OnBar(bar.Time, bar.Open, bar.High, bar.Low, bar.Close, bar.Volume, 0, 0, 0)
			pairIns, _ := symbols.Resolve(pair)
			prices.SetBarPriceAt(bar.Time, pairIns, bar.Close)
			jobs, _ := accJobs[envKey]
			for _, job := range jobs {
				engine.Of(job).Eng().InitBar(nil)
				job.Strat.OnBar(job)
			}
		}
	}
}
