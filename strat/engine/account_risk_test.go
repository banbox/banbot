package engine

import (
	"math"
	"reflect"
	"testing"

	"github.com/banbox/banbot/marketstate"
	"github.com/banbox/banbot/rtenv"
	"github.com/banbox/banbot/strat"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/catalog"
	"github.com/banbox/banexg"
	ta "github.com/banbox/banta"
	"go.uber.org/zap/zapcore"
)

func TestEnterReqCloneAndZapFieldsCompleteness(t *testing.T) {
	orig := &strat.EnterReq{
		CommandID:       "cmd-1",
		Tag:             "atr_breakout",
		StratName:       "demo:atr",
		Short:           true,
		OrderType:       core.OrderTypeLimit,
		Limit:           1950.5,
		Stop:            1960.0,
		CrossedStop:     1960.0,
		OCOGroup:        "straddle-1",
		CostRate:        0.75,
		RiskRate:        0.015,
		LegalCost:       1200.0,
		Leverage:        5.0,
		Amount:          0.6,
		StopLossVal:     40.0,
		StopLoss:        2010.0,
		StopLossLimit:   2015.0,
		StopLossRate:    0.5,
		StopLossTag:     "atr_sl",
		ActivationPrice: 1900.0,
		CallbackPct:     1.2,
		TakeProfitVal:   80.0,
		TakeProfit:      1850.0,
		TakeProfitLimit: 1845.0,
		TakeProfitRate:  0.8,
		TakeProfitTag:   "atr_tp",
		TakeProfits: []strat.TakeProfitTarget{
			{Price: 1880.0, Val: 70.0, Rate: 0.035, Limit: 1882.0, ExitRate: 0.5, MoveSLToBreakeven: true, Tag: "tp1"},
		},
		StopBars:   6,
		ClientID:   "cli-9",
		Infos:      map[string]string{"regime": "trend"},
		Log:        true,
		Rolled:     true,
		SignalSid:  9,
		DecisionTF: "1m",
	}

	rv := reflect.ValueOf(orig).Elem()
	rt := rv.Type()
	for i := 0; i < rv.NumField(); i++ {
		// unexported fields are not request data (refusal is OpenOrder's answer) and are never cloned
		if rt.Field(i).IsExported() && rv.Field(i).IsZero() {
			t.Fatalf("test fixture left EnterReq.%s at zero value; populate every field to verify Clone completeness", rt.Field(i).Name)
		}
	}

	cloned := orig.Clone()
	if !reflect.DeepEqual(orig, cloned) {
		t.Fatalf("Clone() mismatch:\ngot:  %+v\nwant: %+v", cloned, orig)
	}
	cloned.Infos["regime"] = "mutated"
	if orig.Infos["regime"] != "trend" {
		t.Fatal("Clone() shared Infos map with original")
	}
	cloned.TakeProfits[0].Tag = "mutated"
	if orig.TakeProfits[0].Tag != "tp1" {
		t.Fatal("Clone() shared TakeProfits slice with original")
	}

	fields := orig.GetZapFields(nil)
	hasRiskRate := false
	for _, f := range fields {
		if f.Key == "riskRate" && f.Type == zapcore.Float64Type && math.Float64frombits(uint64(f.Integer)) == 0.015 {
			hasRiskRate = true
		}
	}
	if !hasRiskRate {
		t.Fatalf("GetZapFields did not include riskRate=0.015: %+v", fields)
	}
}

func TestStratJobAccountAPIsFallbackAndDrawdown(t *testing.T) {
	var nilJob *strat.StratJob
	if got := nilJob.Wallet().Equity(); got <= 0 || math.IsNaN(got) || math.IsInf(got, 0) {
		t.Fatalf("nil job AccountEquity() = %v, want finite > 0", got)
	}
	if got := nilJob.Wallet().Available(); got != 0 {
		t.Fatalf("nil job AvailableBalance() = %v, want 0", got)
	}
	if got := nilJob.Wallet().Drawdown(); got != 0 {
		t.Fatalf("nil job AccountDrawdown() = %v, want 0", got)
	}

	// Zero-config explicit job falls back to a dust amount (no global minimum stake) without touching legacy globals.
	emptyCore, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer emptyCore.Close()
	emptyCore.SetMode(core.ModeBacktest)
	emptyClock := btime.NewClockState(true, nil)
	emptyState := NewStateWithEnv(&rtenv.Env{Core: emptyCore, Clock: emptyClock, Config: config.WrapSpec(&config.Config{}, ""), Symbols: catalog.NewCatalog()})
	zeroJob := &strat.StratJob{Strat: stratWith(&strat.TradeStrat{
		Spec: strat.Spec{
			Name: "zero",
		},
	}, nil, nil, nil, nil), Account: "default"}
	Of(zeroJob).BindRuntimeState(emptyState, emptyCore, emptyClock)
	if got := zeroJob.Wallet().Equity(); got != core.AmtDust {
		t.Fatalf("zero-config AccountEquity() = %v, want %v", got, core.AmtDust)
	}
	if got := zeroJob.Wallet().Available(); got != core.AmtDust {
		t.Fatalf("zero-config AvailableBalance() = %v, want %v", got, core.AmtDust)
	}
	if got := zeroJob.Wallet().Drawdown(); got != 0 {
		t.Fatalf("zero-config AccountDrawdown() = %v, want 0", got)
	}

	// WalletAmounts fallback before wallet initialization and during warmup.
	cfgWithWallet := &config.Config{
		BaseCurrency:  "USDT",
		StakeAmount:   200,
		WalletAmounts: map[string]float64{"USDT": 10000},
		Accounts:      map[string]*config.AccountConfig{"default": {}},
	}
	stateWithWallet := NewStateWithEnv(&rtenv.Env{Core: emptyCore, Clock: emptyClock, Config: config.WrapSpec(cfgWithWallet, ""), Symbols: catalog.NewCatalog()})
	job := &strat.StratJob{
		Strat: stratWith(&strat.TradeStrat{
			Spec: strat.Spec{
				Name: "wallet_fb",
			},
		}, cfgWithWallet, nil, nil, nil),
		Account: "default",
	}
	Of(job).BindRuntimeState(stateWithWallet, emptyCore, emptyClock)
	if got := job.Wallet().Equity(); got != 10000 {
		t.Fatalf("uninitialized wallet AccountEquity() = %v, want 10000", got)
	}
	if got := job.Wallet().Available(); got != 10000 {
		t.Fatalf("uninitialized wallet AvailableBalance() = %v, want 10000", got)
	}

	// StakeAmount fallback when WalletAmounts is absent.
	cfgStakeOnly := &config.Config{
		StakeAmount: 350,
		Accounts:    map[string]*config.AccountConfig{"default": {}},
	}
	stateStake := NewStateWithEnv(&rtenv.Env{Core: emptyCore, Clock: emptyClock, Config: config.WrapSpec(cfgStakeOnly, ""), Symbols: catalog.NewCatalog()})
	stakeJob := &strat.StratJob{
		Strat: stratWith(&strat.TradeStrat{
			Spec: strat.Spec{
				Name: "stake_fb",
			},
		}, cfgStakeOnly, nil, nil, nil),
		Account: "default",
	}
	Of(stakeJob).BindRuntimeState(stateStake, emptyCore, emptyClock)
	if got := stakeJob.Wallet().Equity(); got != 350 {
		t.Fatalf("stake fallback AccountEquity() = %v, want 350", got)
	}

	// Live/backtest metrics progression: compounding -> drawdown -> recovery -> depletion.
	current := strat.AccountMetrics{Equity: 10000, Available: 8000, Valid: true}
	owner := new(int)
	if bindErr := stateWithWallet.BindAccountMetrics(owner, "default", func(string) strat.AccountMetrics {
		return current
	}); bindErr != nil {
		t.Fatalf("BindAccountMetrics failed: %v", bindErr)
	}

	if eq, ava, dd := job.Wallet().Equity(), job.Wallet().Available(), job.Wallet().Drawdown(); eq != 10000 || ava != 8000 || dd != 0 {
		t.Fatalf("initial metrics = (%v, %v, %v), want (10000, 8000, 0)", eq, ava, dd)
	}

	// Warmup must not overwrite HWM or expose live drift; returns fallback equity and 0 drawdown.
	current = strat.AccountMetrics{Equity: 50000, Available: 50000, Valid: true}
	Of(job).SetWarmUp(true)
	if eq, dd := job.Wallet().Equity(), job.Wallet().Drawdown(); eq != 10000 || dd != 0 {
		t.Fatalf("warmup metrics = (%v, %v), want (10000, 0)", eq, dd)
	}
	Of(job).SetWarmUp(false)

	// Peak rises to 12500.
	current = strat.AccountMetrics{Equity: 12500, Available: 9500, Valid: true}
	if eq, ava, dd := job.Wallet().Equity(), job.Wallet().Available(), job.Wallet().Drawdown(); eq != 12500 || ava != 9500 || dd != 0 {
		t.Fatalf("peak metrics = (%v, %v, %v), want (12500, 9500, 0)", eq, ava, dd)
	}

	// Drawdown to 10000 -> (12500 - 10000) / 12500 = 0.20.
	current = strat.AccountMetrics{Equity: 10000, Available: 7000, Valid: true}
	if dd := job.Wallet().Drawdown(); math.Abs(dd-0.20) > 1e-12 {
		t.Fatalf("AccountDrawdown() = %.12f, want 0.20", dd)
	}

	// Another job on the same runtime & account shares the same High-Water Mark.
	peerJob := &strat.StratJob{
		Strat: stratWith(&strat.TradeStrat{
			Spec: strat.Spec{
				Name: "peer",
			},
		}, cfgWithWallet, nil, nil, nil),
		Account: "default",
	}
	Of(peerJob).BindRuntimeState(stateWithWallet, emptyCore, emptyClock)
	if dd := peerJob.Wallet().Drawdown(); math.Abs(dd-0.20) > 1e-12 {
		t.Fatalf("peer job AccountDrawdown() = %.12f, want 0.20", dd)
	}

	// Depleted account (equity <= 0 after positive peak): positive dust equity, 0 available, 1.0 drawdown.
	current = strat.AccountMetrics{Equity: -25, Available: -10, Valid: true}
	if eq := job.Wallet().Equity(); eq != core.AmtDust {
		t.Fatalf("depleted AccountEquity() = %v, want %v (positive dust)", eq, core.AmtDust)
	}
	if ava := job.Wallet().Available(); ava != 0 {
		t.Fatalf("depleted AvailableBalance() = %v, want 0", ava)
	}
	if dd := job.Wallet().Drawdown(); dd != 1 {
		t.Fatalf("depleted AccountDrawdown() = %v, want 1", dd)
	}
}

func newRiskSizingTestJob(t *testing.T, market string, cfg *config.Config, equity float64, closePrice, volume float64) (*strat.StratJob, *strat.AccountMetrics) {
	t.Helper()
	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(coreState.Close)
	coreState.SetMode(core.ModeBacktest)

	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(1_700_000_060_000)

	symbolName := "ETH/USDT:USDT"
	if market == banexg.MarketSpot {
		symbolName = "ETH/USDT"
	}
	exs := &orm.Instrument{ID: 1, Scope: "binance", Kind: orm.KindPerp, Symbol: symbolName, Base: "ETH", Quote: "USDT", Settle: "USDT"}
	if market == banexg.MarketSpot {
		exs.Kind, exs.Settle = orm.KindSpot, ""
	}
	symbols := catalog.NewCatalog()
	if setErr := symbols.SetInstruments([]*orm.Instrument{exs}); setErr != nil {
		t.Fatal(setErr)
	}

	prices := marketstate.NewPriceState()
	prices.SetBarPriceAt(clock.TimeMS(), exs, closePrice)

	env, envErr := ta.NewBarEnv("binance", market, symbolName, "1h")
	if envErr != nil {
		t.Fatal(envErr)
	}
	for i := 0; i < 5; i++ {
		ts := clock.TimeMS() - int64(5-i)*3600_000
		if bErr := env.OnBar(ts, closePrice, closePrice*1.01, closePrice*0.99, closePrice, volume, closePrice*volume, volume*0.5, 100); bErr != nil {
			t.Fatal(bErr)
		}
	}

	state := NewStateWithEnv(&rtenv.Env{Core: coreState, Clock: clock, Config: config.WrapSpec(cfg, ""), Symbols: symbols})
	metrics := &strat.AccountMetrics{Equity: equity, Available: equity, Valid: true}
	owner := new(int)
	if bindErr := state.BindAccountMetrics(owner, "default", func(string) strat.AccountMetrics {
		return *metrics
	}); bindErr != nil {
		t.Fatal(bindErr)
	}

	stgy := stratWith(&strat.TradeStrat{
		Spec: strat.Spec{
			Name: "test:risk",
		},
	}, cfg, nil, coreState, clock)
	job := jobWith(&strat.StratJob{
		Strat:     stgy,
		Env:       env,
		DataHub:   strat.NewDataHub(),
		Ins:       exs,
		TimeFrame: "1h",
		Account:   "default",
	}, strat.Runtime{Symbols: symbols})
	Of(job).BindRuntimeState(state, coreState, clock)
	Of(job).BindRuntimeMarket(prices, clock)
	return job, metrics
}

func TestOpenOrderRiskRateSizingAndSafetyGates(t *testing.T) {
	baseCfg := &config.Config{
		StakeAmount: 100,
		Leverage:    5,
		OpenVolRate: 1,
		Accounts:    map[string]*config.AccountConfig{"default": {Leverage: 5}},
	}
	job, metrics := newRiskSizingTestJob(t, banexg.MarketLinear, baseCfg, 10000, 2000, 1000)

	// 1) Long ATR StopLossVal: equity=10000, risk=1% ($100), price=2000, SL distance=80 (4%) => LegalCost=2500, SL=1920.
	reqLong := &strat.EnterReq{Tag: "long_atr", RiskRate: 0.01, StopLossVal: 80}
	if err := Of(job).SubmitEnter(reqLong); err != nil {
		t.Fatalf("OpenOrder long_atr failed: %v", err)
	}
	if math.Abs(reqLong.LegalCost-2500) > 1e-9 || math.Abs(reqLong.StopLoss-1920) > 1e-9 {
		t.Fatalf("long_atr LegalCost=%v StopLoss=%v, want 2500 and 1920", reqLong.LegalCost, reqLong.StopLoss)
	}

	// 2) Compounding: equity grows to 15000 => LegalCost scales to 3750.
	metrics.Equity = 15000
	reqCompound := &strat.EnterReq{Tag: "long_compound", RiskRate: 0.01, StopLossVal: 80}
	if err := Of(job).SubmitEnter(reqCompound); err != nil {
		t.Fatalf("OpenOrder long_compound failed: %v", err)
	}
	if math.Abs(reqCompound.LegalCost-3750) > 1e-9 {
		t.Fatalf("compounded LegalCost=%v, want 3750", reqCompound.LegalCost)
	}
	metrics.Equity = 10000

	// 3) Short with StopLossVal=100 (5% of 2000), risk=1% ($100) => LegalCost=2000, SL=2100.
	reqShort := &strat.EnterReq{Tag: "short_atr", Short: true, RiskRate: 0.01, StopLossVal: 100}
	if err := Of(job).SubmitEnter(reqShort); err != nil {
		t.Fatalf("OpenOrder short_atr failed: %v", err)
	}
	if math.Abs(reqShort.LegalCost-2000) > 1e-9 || math.Abs(reqShort.StopLoss-2100) > 1e-9 {
		t.Fatalf("short_atr LegalCost=%v StopLoss=%v, want 2000 and 2100", reqShort.LegalCost, reqShort.StopLoss)
	}

	// 4) Limit entry + explicit StopLoss price: Limit=1950 (<2000), StopLoss=1872 (4% of 1950) => LegalCost=2500.
	reqLimit := &strat.EnterReq{Tag: "limit_sl", Limit: 1950, StopLoss: 1872, RiskRate: 0.01}
	if err := Of(job).SubmitEnter(reqLimit); err != nil {
		t.Fatalf("OpenOrder limit_sl failed: %v", err)
	}
	if math.Abs(reqLimit.LegalCost-2500) > 1e-9 || math.Abs(reqLimit.StopLoss-1872) > 1e-9 {
		t.Fatalf("limit_sl LegalCost=%v StopLoss=%v, want 2500 and 1872", reqLimit.LegalCost, reqLimit.StopLoss)
	}

	// 5) Strategy default StopLoss (2%) + RiskRate (1%) => LegalCost = 100 / 0.02 = 5000.
	job.Strat.StopLoss = 0.02
	reqStratSL := &strat.EnterReq{Tag: "strat_sl", RiskRate: 0.01}
	if err := Of(job).SubmitEnter(reqStratSL); err != nil {
		t.Fatalf("OpenOrder strat_sl failed: %v", err)
	}
	if math.Abs(reqStratSL.LegalCost-5000) > 1e-9 {
		t.Fatalf("strat_sl LegalCost=%v, want 5000", reqStratSL.LegalCost)
	}
	job.Strat.StopLoss = 0

	// 6) Explicit Amount overrides RiskRate.
	reqAmt := &strat.EnterReq{Tag: "explicit_amt", Amount: 0.75, RiskRate: 0.01, StopLossVal: 80}
	if err := Of(job).SubmitEnter(reqAmt); err != nil {
		t.Fatalf("OpenOrder explicit_amt failed: %v", err)
	}
	if reqAmt.Amount != 0.75 || reqAmt.LegalCost != 0 {
		t.Fatalf("explicit Amount altered: Amount=%v LegalCost=%v", reqAmt.Amount, reqAmt.LegalCost)
	}

	// 7) RiskRate without any stop-loss falls back to StakeAmount * CostRate (100 * 1 = 100).
	reqNoSL := &strat.EnterReq{Tag: "no_sl_fallback", RiskRate: 0.01}
	if err := Of(job).SubmitEnter(reqNoSL); err != nil {
		t.Fatalf("OpenOrder no_sl_fallback failed: %v", err)
	}
	if math.Abs(reqNoSL.LegalCost-100) > 1e-9 {
		t.Fatalf("no_sl_fallback LegalCost=%v, want 100", reqNoSL.LegalCost)
	}

	// 8) Max leverage cap: StopLossVal=1 (0.05%) => raw LegalCost=200,000, capped at equity * leverage = 50,000 (or req.Leverage=3 => 30,000).
	reqLvgCap := &strat.EnterReq{Tag: "lvg_cap", Leverage: 3, RiskRate: 0.01, StopLossVal: 1}
	if err := Of(job).SubmitEnter(reqLvgCap); err != nil {
		t.Fatalf("OpenOrder lvg_cap failed: %v", err)
	}
	if math.Abs(reqLvgCap.LegalCost-30000) > 1e-9 {
		t.Fatalf("lvg_cap LegalCost=%v, want 30000", reqLvgCap.LegalCost)
	}

	// Spot leverage cap is 1x equity (10000).
	spotJob, _ := newRiskSizingTestJob(t, banexg.MarketSpot, baseCfg, 10000, 2000, 1000)
	reqSpotCap := &strat.EnterReq{Tag: "spot_cap", RiskRate: 0.01, StopLossVal: 1}
	if err := Of(spotJob).SubmitEnter(reqSpotCap); err != nil {
		t.Fatalf("OpenOrder spot_cap failed: %v", err)
	}
	if math.Abs(reqSpotCap.LegalCost-10000) > 1e-9 {
		t.Fatalf("spot_cap LegalCost=%v, want 10000", reqSpotCap.LegalCost)
	}

	// 9) max_stake_amt cap.
	cappedCfg := &config.Config{
		StakeAmount: 100,
		Leverage:    5,
		MaxStakeAmt: 1800,
		OpenVolRate: 1,
		Accounts:    map[string]*config.AccountConfig{"default": {Leverage: 5}},
	}
	maxStakeJob, _ := newRiskSizingTestJob(t, banexg.MarketLinear, cappedCfg, 10000, 2000, 1000)
	reqMaxStake := &strat.EnterReq{Tag: "max_stake_cap", RiskRate: 0.01, StopLossVal: 80}
	if err := Of(maxStakeJob).SubmitEnter(reqMaxStake); err != nil {
		t.Fatalf("OpenOrder max_stake_cap failed: %v", err)
	}
	if math.Abs(reqMaxStake.LegalCost-1800) > 1e-9 {
		t.Fatalf("max_stake_cap LegalCost=%v, want 1800", reqMaxStake.LegalCost)
	}

	// 10) open_vol_rate cap: avgVol=0.4 ETH, openVolRate=1.0, price=2000 => max notional=800.
	lowVolJob, _ := newRiskSizingTestJob(t, banexg.MarketLinear, baseCfg, 10000, 2000, 0.4)
	reqVolCap := &strat.EnterReq{Tag: "vol_cap", RiskRate: 0.01, StopLossVal: 80}
	if err := Of(lowVolJob).SubmitEnter(reqVolCap); err != nil {
		t.Fatalf("OpenOrder vol_cap failed: %v", err)
	}
	if math.Abs(reqVolCap.LegalCost-800) > 1e-9 {
		t.Fatalf("vol_cap LegalCost=%v, want 800", reqVolCap.LegalCost)
	}

	// 11) No global minimum stake: tiny equity=100, RiskRate=0.001, SL=10% => LegalCost=1 is queued; the minimum
	// order is the rule set's (a bridge refusing below_min_notional turns it into EvtOrderRejected).
	tinyJob, _ := newRiskSizingTestJob(t, banexg.MarketLinear, baseCfg, 100, 2000, 1000)
	tinyJob.Strat.OnEvent = func(*strat.StratJob, *strat.Event) {}
	jobStateOf(tinyJob).BindAccountBridge(&fakeBridge{probe: func(p strat.EntryProbe) strat.EntryVerdict {
		if p.CostBase < 5 {
			return strat.EntryVerdict{Reason: "below_min_notional"}
		}
		return strat.EntryVerdict{}
	}})
	if err := Of(tinyJob).SubmitEnter(&strat.EnterReq{Tag: "too_small", RiskRate: 0.001, StopLossVal: 200}); err != nil {
		t.Fatalf("a typed refusal is not an error: %v", err.Short())
	}
	if Of(tinyJob).PendingEntryCount() != 0 || jobStateOf(tinyJob).RejectCounts()["below_min_notional"] != 1 {
		t.Fatalf("tiny risk-sized cost: pending=%d counts=%v", Of(tinyJob).PendingEntryCount(), jobStateOf(tinyJob).RejectCounts())
	}

	// 12) Invalid RiskRate and invalid stop-loss direction rejected.
	for _, badRate := range []float64{-0.01, 1.01, math.NaN(), math.Inf(1)} {
		if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "bad_rate", RiskRate: badRate, StopLossVal: 80}); err == nil {
			t.Fatalf("expected error for invalid RiskRate=%v", badRate)
		}
	}
	if err := Of(job).SubmitEnter(&strat.EnterReq{Tag: "bad_sl_dir", RiskRate: 0.01, StopLoss: 2100}); err == nil {
		t.Fatal("expected error for long StopLoss above entry price")
	}
}
