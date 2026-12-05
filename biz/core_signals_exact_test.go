package biz

import (
	"crypto/sha256"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/banbox/banbot/btime"
	"github.com/banbox/banbot/com"
	"github.com/banbox/banbot/config"
	"github.com/banbox/banbot/core"
	"github.com/banbox/banbot/orm"
	"github.com/banbox/banbot/orm/ormo"
	"github.com/banbox/banbot/strat"
	"github.com/banbox/banexg"
	"github.com/sasha-s/go-deadlock"
)

// configure can attach a signal hook to the local order manager before replay.
func runCoreSignalsExact(t *testing.T, configure func(*LocalOrderMgr)) blResult {
	t.Helper()
	previous := deadlock.Opts.Disable
	deadlock.Opts.Disable = true
	defer func() { deadlock.Opts.Disable = previous }()

	blRegisterStrategies()
	const symbol = "BTC/USDT:USDT"
	pairs := []string{symbol}
	coreState, err := core.NewState(nil)
	if err != nil {
		t.Fatal(err)
	}
	defer coreState.Close()
	coreState.SetRunMode(core.RunModeBackTest)
	coreState.BackTestMode = true
	coreState.Market = banexg.MarketLinear
	coreState.IsContract = true
	coreState.ExgName = "binance"
	coreState.SetPairs(pairs, nil)

	clock := btime.NewClockState(true, nil)
	clock.SetTimeMS(blStartMS - blWarmBars*blTFMS)
	symbols := orm.NewSymbolStateWithAllocatorAndIdentity(orm.NewSIDAllocator(), "binance", banexg.MarketLinear)
	exs := &orm.ExSymbol{ID: 1, Exchange: "binance", Market: banexg.MarketLinear, Symbol: symbol}
	if err := symbols.CacheExSymbolChecked(exs); err != nil {
		t.Fatal(err)
	}
	account := &config.AccountConfig{Leverage: 5, MaxOpenOrders: 60}
	cfg := config.NewSnapshotWithDirs(&config.Config{
		Name:          "core-signals-exact",
		MarketType:    banexg.MarketLinear,
		StakeAmount:   200,
		Leverage:      5,
		OpenVolRate:   1,
		BTNetCost:     15,
		BTSlippageBps: 2,
		BTFundingApr:  10,
		MaxOpenOrders: 60,
		MaxSimulOpen:  60,
		WalletAmounts: map[string]float64{"USDT": 20_000},
		Accounts:      map[string]*config.AccountConfig{"default": account},
		RunTimeframes: []string{blTF},
		Pairs:         pairs,
		RunPolicy:     []*config.RunPolicyConfig{{Name: "bl:ma_cross"}},
	}, t.TempDir(), "")
	exchange := newBLExchange()
	deps := RuntimeDeps{
		Core:           coreState,
		Clock:          clock,
		Market:         com.NewMarketStateWithExchange("binance", exchange),
		Batch:          strat.NewBatchState(),
		Strategies:     strat.NewState(),
		Orders:         ormo.NewOrderState(),
		Trading:        NewTradingState(),
		Config:         cfg,
		Accounts:       map[string]*config.AccountConfig{"default": account},
		AccountsMu:     &sync.RWMutex{},
		Symbols:        symbols,
		Exchange:       exchange,
		DefaultAccount: "default",
	}
	if err := BindRuntimeDeps(deps); err != nil {
		t.Fatal(err)
	}
	deps.Orders.SetTask("default", &ormo.BotTask{ID: 1})
	wallets := InitFakeWalletsWithRuntimeDeps(deps)
	InitLocalOrderMgrWithRuntimeDeps(deps, func(*ormo.InOutOrder, bool) {}, false)
	if configure != nil {
		manager, ok := GetOdMgrWithState(deps.Trading, "default").(*LocalOrderMgr)
		if !ok {
			t.Fatal("fixture requires a local order manager")
		}
		configure(manager)
	}
	scores := map[string]map[string]float64{symbol: {blTF: 1}}
	if _, _, err := strat.LoadStratJobsWithState(deps.Strategies, coreState, symbols, pairs, scores, deps.Orders); err != nil {
		t.Fatal(err)
	}
	InitOdSubsWithRuntimeDeps(&deps)
	trader, trErr := NewTraderWithRuntimeDeps(deps)
	if trErr != nil {
		t.Fatal(trErr)
	}

	openOrders := func() []*ormo.InOutOrder {
		openMap, lock := deps.Orders.GetOpenODs("default")
		lock.Lock()
		defer lock.Unlock()
		orders := make([]*ormo.InOutOrder, 0, len(openMap))
		for _, od := range openMap {
			orders = append(orders, od)
		}
		return orders
	}

	var equity strings.Builder
	const bars = 600
	for _, bar := range blGenBars() {
		if bar.ms >= blStartMS+bars*blTFMS {
			break
		}
		if bar.sym != 0 {
			continue
		}
		endMS := bar.ms + blTFMS
		trader.SetTimeMS(endMS)
		evt := orm.NewDataSeriesFromKline(exs, blTF, &banexg.Kline{
			Time: bar.ms, Open: bar.o, High: bar.h, Low: bar.l, Close: bar.c, Volume: 100_000, Quote: bar.c * 100_000,
		}, nil, true, true)
		evt.EndMS = endMS
		evt.IsWarmUp = bar.warm
		if err := trader.FeedDataSeries(evt); err != nil {
			t.Fatalf("feed %s@%d: %v", symbol, bar.ms, err)
		}
		if !bar.warm && (endMS-blStartMS)%(20*blTFMS) == 0 {
			open := openOrders()
			fmt.Fprintf(&equity, "%d equity=%s open=%d\n", endMS, blNum(wallets.EquityWithOrders(open)), len(open))
		}
	}
	if err := CleanUpOdMgrWithState(deps.Trading); err != nil {
		t.Fatal(err)
	}
	open := openOrders()
	fmt.Fprintf(&equity, "final equity=%s total=%s available=%s open=%d\n",
		blNum(wallets.EquityWithOrders(open)), blNum(wallets.TotalLegal(nil, true)), blNum(wallets.AvaLegal(nil)), len(open))

	orders := append(deps.Orders.HistoricalOrders(), open...)
	sort.Slice(orders, func(i, j int) bool { return orders[i].ID < orders[j].ID })
	var out strings.Builder
	for _, order := range orders {
		blDumpOrder(&out, order)
	}
	return blResult{orders: out.String(), equity: equity.String()}
}

func TestCoreSignalsExactFixture(t *testing.T) {
	first := runCoreSignalsExact(t, nil)
	second := runCoreSignalsExact(t, nil)
	for _, stream := range []struct {
		name, first, second, wantHash string
	}{
		{"orders.txt", first.orders, second.orders, "dd623f5c84b6ef0aea3ed435b3b22b566035b202ba4ce845feadc40af7e1a83b"},
		{"equity.txt", first.equity, second.equity, "e8b8da7f04c0fe8a881718cd7aef10d4c52b7f9b2a8018afc5d5cd50fb382985"},
	} {
		if stream.first != stream.second {
			t.Errorf("%s changed between fixture runs", stream.name)
		}
		gotHash := fmt.Sprintf("%x", sha256.Sum256([]byte(stream.first)))
		if gotHash != stream.wantHash {
			t.Errorf("%s SHA-256 = %s, want %s", stream.name, gotHash, stream.wantHash)
		}
		t.Logf("%s lines=%d sha256=%s", stream.name, strings.Count(stream.first, "\n"), gotHash)
	}
	// Point this at an existing scratch directory to compare raw dumps with cmp.
	if dir := os.Getenv("BANBOT_CORE_SIGNALS_EXACT_DIR"); dir != "" {
		for name, body := range map[string]string{"orders.txt": first.orders, "equity.txt": first.equity} {
			if err := os.WriteFile(filepath.Join(dir, name), []byte(body), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}
}
