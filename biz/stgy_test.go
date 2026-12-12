package biz

import (
	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/com"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/exg"
	"github.com/banbox/banbot/internal/testutil"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/banbox/banexg/errs"
	utils2 "github.com/banbox/banexg/utils"
	ta "github.com/banbox/banta"
	"strings"
	"testing"
)

// initApp loads the process configuration and returns the exchange built from
// it; the exchange is owned by the caller, not by a package global.
func initApp() (banexg.BanExchange, *errs.Error) {
	var args config.CmdArgs
	args.Init()
	if dir, text, ok := testutil.HermeticDBConfig(); ok {
		args = config.CmdArgs{NoDefault: true, DataDir: dir, ConfigData: text}
	}
	snapshot, err := config.LoadRuntimeSnapshot(&args)
	if err != nil {
		return nil, err
	}
	args.SetLog(true)
	cfg := snapshot.View()
	markets, err := exg.NewMarkets(cfg, exg.MarketOptions{Env: cfg.Env})
	if err != nil {
		return nil, err
	}
	market, err := markets.Sole("strategy run test")
	if err != nil {
		return nil, err
	}
	orm.SetDefaultConfig(cfg)
	return market.DataExchange(), orm.Setup()
}

func TestStratRun(t *testing.T) {
	testutil.RequireIntegration(t)
	exchange, err := initApp()
	if err != nil {
		panic(err)
	}
	info := exchange.Info()
	exgName, market := info.ID, info.MarketType
	symbols := orm.NewCatalogForVenue(exgName)
	_, err = orm.LoadMarketsWithSymbolState(symbols, exchange, false)
	if err != nil {
		// the test loads the live exchange market list: an unreachable or geo-blocked venue is no code failure
		if err.Code == errs.CodeNetFail || strings.Contains(err.Message(), "exchange request failed") {
			t.Skipf("live exchange is not reachable from this host: %v", err)
		}
		panic(err)
	}
	prices := com.NewPriceState()
	barNum := 300
	tf := "1h"
	tfMSecs := int64(utils2.TFToSecs(tf) * 1000)
	pairs := []string{"ETC/USDT:USDT", "AVAX/USDT:USDT", "DOT/USDT:USDT", "LTC/USDT:USDT", "ETH/USDT:USDT",
		"ARPA/USDT:USDT", "SOL/USDT:USDT", "1000XEC/USDT:USDT", "DOGE/USDT:USDT", "MANA/USDT:USDT",
		"SAND/USDT:USDT", "BLUR/USDT:USDT", "1000LUNC/USDT:USDT", "BCH/USDT:USDT", "ID/USDT:USDT",
		"SFP/USDT:USDT", "WAVES/USDT:USDT", "CHZ/USDT:USDT", "MASK/USDT:USDT", "BNB/USDT:USDT"}
	stagy := strat.NewState().NewStrategy(&config.RunPolicyConfig{Name: "hammer"})
	if stagy == nil {
		panic("load strategy fail")
	}
	accJobs := make(map[string]map[string]*strat.StratJob)
	envs := make(map[string]*ta.BarEnv)
	if err = orm.EnsureCurSymbolsWithSymbolState(symbols, exchange, pairs); err != nil {
		panic(err)
	}
	for _, symbol := range pairs {
		exs, err := symbols.Resolve(symbol)
		if err != nil {
			panic(err)
		}
		envKey := strings.Join([]string{symbol, tf}, "_")
		env, _ := ta.NewBarEnv(exgName, market, symbol, tf)
		env.MaxCache = core.NumTaCache
		envs[envKey] = env
		job := &strat.StratJob{
			Strat:         stagy,
			Env:           env,
			Ins:           exs,
			TimeFrame:     tf,
			TPMaxs:        make(map[int64]float64),
			CloseLong:     true,
			CloseShort:    true,
			ExgStopLoss:   true,
			ExgTakeProfit: true,
		}
		jobs, ok := accJobs[envKey]
		if !ok {
			jobs = make(map[string]*strat.StratJob)
			accJobs[envKey] = jobs
		}
		jobs[job.Strat.Name] = job
	}
	curTime := utils2.AlignTfMSecs(btime.TimeMS(), tfMSecs) - tfMSecs*int64(barNum)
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
				job.InitBar(nil)
				job.Strat.OnBar(job)
			}
		}
	}
}
